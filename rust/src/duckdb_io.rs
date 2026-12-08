//! An `ObjectStore` whose reads go through the engine's file system, so a table
//! opened with it reads its files through DuckDB's external file cache.
//!
//! The engine supplies one read callback. Each call is stateless: it opens the
//! file, reports its size, modification time and version tag through the
//! [`HudiReadSink`], is told which bytes to copy, and copies them into a buffer
//! the sink owns. Listing, writes, deletes and copies go to a fallback store
//! built from the table URI and storage options the way hudi-rs builds its own.
//! A file the store has just listed is read with the size, modification time
//! and version tag the listing reported, and a base file a plan has just found
//! with the size the plan found, so the engine need not ask the store for them
//! before reading.
#![allow(clippy::missing_safety_doc)]

use std::collections::{HashMap, HashSet};
use std::ffi::{c_char, c_void, CString};
use std::fmt;
use std::ops::Range;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant, UNIX_EPOCH};

use bytes::Bytes;
use futures::stream::{self, BoxStream, StreamExt};
use hudi::error::CoreError;
use hudi::object_store::path::Path;
use hudi::object_store::{
    self, Attributes, CopyOptions, GetOptions, GetRange, GetResult, GetResultPayload, ListResult,
    MultipartUpload, ObjectMeta, ObjectStore, ObjectStoreExt, ObjectStoreScheme,
    PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use url::{Position, Url};

/// The read succeeded.
pub const HUDI_IO_OK: i32 = 0;
/// The file does not exist.
pub const HUDI_IO_NOT_FOUND: i32 = 1;
/// Any other failure; the message is in the sink.
pub const HUDI_IO_ERROR: i32 = 2;
/// The engine may not read the file (an authorization failure); the message is
/// in the sink.
pub const HUDI_IO_DENIED: i32 = 3;
/// The file is not the version the read was offered (see
/// `hudi_read_sink_hint`); the message is in the sink.
pub const HUDI_IO_CHANGED: i32 = 4;
/// The engine's *host* (a DuckDB file system) denied the read under its own
/// policy (e.g. `disabled_filesystems`); the message is in the sink. Unlike
/// `HUDI_IO_DENIED` this must never trigger the open-table fallback to hudi-rs
/// native I/O.
pub const HUDI_IO_HOST_DENIED: i32 = 5;

/// Read `uri` (NUL-terminated) into `sink`. Called from tokio blocking threads,
/// concurrently, so it must be thread-safe.
pub type HudiReadFn =
    unsafe extern "C" fn(ctx: *mut c_void, uri: *const c_char, sink: *mut HudiReadSink) -> i32;

/// Release `ctx`. Called once, when the last store using it is dropped, from
/// whichever thread drops it.
pub type HudiReleaseFn = unsafe extern "C" fn(ctx: *mut c_void);

/// The engine's file I/O: an opaque context and the callbacks that use it.
#[repr(C)]
pub struct HudiFileIo {
    pub ctx: *mut c_void,
    pub read: Option<HudiReadFn>,
    pub release: Option<HudiReleaseFn>,
    /// When true, `read` runs on the thread that is driving the read (the
    /// statement's own executor thread) rather than on the engine's blocking
    /// pool: a table whose S3 secret is ephemeral reads through the
    /// connection, and that read must not run on a pool thread that could
    /// outlive the statement's teardown (and so race the query thread's
    /// non-atomic logger swap).
    pub foreground: bool,
}

/// Owns the engine's context and releases it on drop.
pub struct FileIo {
    ctx: *mut c_void,
    read: HudiReadFn,
    release: Option<HudiReleaseFn>,
    /// The fields of the S3 secret the engine reads the table with, by name;
    /// empty when the engine passed none.
    secret: Vec<(String, String)>,
    /// Run `read` on the driving thread instead of the engine's blocking pool
    /// (see `HudiFileIo::foreground`).
    foreground: bool,
}

// The callbacks are thread-safe by contract, and the context is only passed
// back to them.
unsafe impl Send for FileIo {}
unsafe impl Sync for FileIo {}

impl FileIo {
    /// Take ownership of `io.ctx`. It is released on every path, including
    /// when `io` has no read callback.
    pub unsafe fn take(io: &HudiFileIo) -> Result<Self, String> {
        let owned = FileIo {
            ctx: io.ctx,
            read: io.read.unwrap_or(noop_read),
            release: io.release,
            secret: Vec::new(),
            foreground: io.foreground,
        };
        if io.read.is_none() {
            return Err("hudi: the file I/O has no read callback".into());
        }
        Ok(owned)
    }

    pub fn with_secret(mut self, secret: Vec<(String, String)>) -> Self {
        self.secret = secret;
        self
    }

    pub(crate) fn secret(&self) -> &[(String, String)] {
        &self.secret
    }

    fn read(
        &self,
        uri: &CString,
        request: Request,
        hint: Option<Hint>,
    ) -> Result<Fetched, IoFailure> {
        let mut sink = HudiReadSink::new(request, hint);
        let status = unsafe { (self.read)(self.ctx, uri.as_ptr(), &mut sink) };
        sink.finish(status)
    }
}

unsafe extern "C" fn noop_read(_: *mut c_void, _: *const c_char, _: *mut HudiReadSink) -> i32 {
    HUDI_IO_ERROR
}

impl Drop for FileIo {
    fn drop(&mut self) {
        if let Some(release) = self.release {
            unsafe { release(self.ctx) };
        }
    }
}

/// What one read asks for.
#[derive(Clone, Debug)]
enum Request {
    Head,
    Bytes(Option<GetRange>),
}

impl Request {
    fn is_bounded(&self) -> bool {
        matches!(
            self,
            Request::Head | Request::Bytes(Some(GetRange::Bounded(_)))
        )
    }
}

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// What a listing reported for a file, offered to the engine's read so it can
/// skip asking the store for it.
#[derive(Clone, Debug, PartialEq)]
struct Hint {
    size: u64,
    last_modified_us: i64,
    version: String,
}

/// How long a listing's report is offered: long enough for the reads of the
/// plan that listed the file.
const HINT_TTL: Duration = Duration::from_secs(10);

/// Entries kept before the maps start over, bounding their memory.
const MAX_HINTS: usize = 16_384;

/// Whether a file name is a Hudi write-once log file, whose blocks are
/// appended as new instants complete: a data file's log, `.f1_20240101.log.1_0-1-1`,
/// or a metadata-table partition's log.
fn is_hudi_log(name: &str) -> bool {
    name.contains(".log.")
}

/// Whether Hudi writes `location` once and never rewrites it in place: base
/// files, completed instants and metadata-table partition files. Table configs
/// and the timeline history's version files under `.hoodie/` change in place,
/// and a data file's log file is appended to as new instants complete, so a
/// cached copy of it must be revalidated.
fn written_once(location: &Path) -> bool {
    let parts: Vec<_> = location.parts().collect();
    let Some(at) = parts.iter().position(|p| p.as_ref() == ".hoodie") else {
        // A data file: a base file is written once; a log file is appended to.
        let last = parts.last().map(|p| p.as_ref());
        return !last.map(|n| is_hudi_log(n)).unwrap_or(false);
    };
    match &parts[at + 1..] {
        [name] => name.as_ref().starts_with(|c: char| c.is_ascii_digit()),
        [dir, _] if dir.as_ref() == "timeline" => true,
        [dir, partition, _, ..] => dir.as_ref() == "metadata" && partition.as_ref() != ".hoodie",
        _ => false,
    }
}

/// What listings reported, offered to the engine's reads, and the files whose
/// hinted read failed, which are read from the fallback store from then on.
#[derive(Default)]
struct Hints {
    enabled: bool,
    state: Mutex<HintState>,
}

#[derive(Default)]
struct HintState {
    listed: HashMap<Path, (Hint, Instant)>,
    /// Hintable files the engine has returned bytes or metadata of.
    read: HashSet<Path>,
    bypassed: HashSet<Path>,
}

impl HintState {
    fn insert(&mut self, location: Path, hint: Hint, at: Instant) {
        if self.listed.len() >= MAX_HINTS && !self.listed.contains_key(&location) {
            self.listed.clear();
        }
        self.listed.insert(location, (hint, at));
    }
}

#[derive(Debug, PartialEq)]
enum Lookup {
    Hint(Hint),
    Unknown,
    Bypassed,
}

impl Hints {
    fn new(enabled: bool) -> Self {
        Self {
            enabled,
            state: Mutex::default(),
        }
    }

    fn state(&self) -> std::sync::MutexGuard<'_, HintState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn record(&self, meta: &ObjectMeta) {
        let Some(version) = meta.e_tag.clone() else {
            return;
        };
        if !self.enabled || !written_once(&meta.location) {
            return;
        }
        let hint = Hint {
            size: meta.size,
            last_modified_us: meta.last_modified.timestamp_micros(),
            version,
        };
        self.state()
            .insert(meta.location.clone(), hint, Instant::now());
    }

    /// Offer the sizes a plan found for its base files, with no modification
    /// time or version: the metadata table records only sizes. A read offered one
    /// skips the store's metadata request and does not check the file's
    /// version, which only a file written once allows. A fresh listing's fuller
    /// report is kept.
    fn record_sizes(&self, files: impl IntoIterator<Item = (Path, u64)>) {
        if !self.enabled {
            return;
        }
        let now = Instant::now();
        let mut state = self.state();
        for (location, size) in files {
            if !written_once(&location) {
                continue;
            }
            let listed = state.listed.get(&location).is_some_and(|(hint, at)| {
                !hint.version.is_empty() && now.duration_since(*at) < HINT_TTL
            });
            if !listed {
                let hint = Hint {
                    size,
                    last_modified_us: 0,
                    version: String::new(),
                };
                state.insert(location, hint, now);
            }
        }
    }

    fn lookup(&self, location: &Path) -> Lookup {
        self.lookup_at(location, Instant::now())
    }

    fn lookup_at(&self, location: &Path, now: Instant) -> Lookup {
        let mut state = self.state();
        if state.bypassed.contains(location) {
            return Lookup::Bypassed;
        }
        match state.listed.get(location) {
            Some((hint, at)) if now.duration_since(*at) < HINT_TTL => Lookup::Hint(hint.clone()),
            Some(_) => {
                state.listed.remove(location);
                Lookup::Unknown
            }
            None => Lookup::Unknown,
        }
    }

    fn forget(&self, location: &Path) {
        self.state().listed.remove(location);
    }

    fn mark_read(&self, location: &Path) {
        if !self.enabled || !written_once(location) {
            return;
        }
        let mut state = self.state();
        if state.read.len() >= MAX_HINTS && !state.read.contains(location) {
            state.read.clear();
        }
        state.read.insert(location.clone());
    }

    fn was_read(&self, location: &Path) -> bool {
        self.state().read.contains(location)
    }

    fn bypass(&self, location: &Path) {
        let mut state = self.state();
        state.listed.remove(location);
        if state.bypassed.len() >= MAX_HINTS {
            state.bypassed.clear();
        }
        state.bypassed.insert(location.clone());
    }
}

/// What the engine reported for one read.
#[derive(Debug)]
struct Fetched {
    size: u64,
    last_modified_us: i64,
    version: Option<String>,
    range: Range<u64>,
    data: Vec<u8>,
}

#[derive(Debug)]
enum IoFailure {
    NotFound(String),
    Denied(String),
    /// A *host* denial (a DuckDB file-system policy, e.g. `disabled_filesystems`):
    /// must not produce `AccessDenied`, or the open-table fallback would bypass
    /// the host's policy.
    HostDenied(String),
    InvalidRange(BoxError),
    Changed(String),
    Other(String),
}

/// Collects one read's result. The engine calls the `hudi_read_sink_*`
/// functions on it during its read callback, on the same thread.
pub struct HudiReadSink {
    request: Request,
    hint: Option<Hint>,
    info: Option<(u64, i64)>,
    version: Option<String>,
    range: Range<u64>,
    data: Vec<u8>,
    /// Whether `data` was handed to the engine to fill.
    handed_out: bool,
    invalid_range: Option<BoxError>,
    error: Option<String>,
}

impl HudiReadSink {
    fn new(request: Request, hint: Option<Hint>) -> Self {
        Self {
            request,
            hint,
            info: None,
            version: None,
            range: 0..0,
            data: Vec::new(),
            handed_out: false,
            invalid_range: None,
            error: None,
        }
    }

    /// Record the file's size and modification time, and choose the bytes to
    /// read: `None` when none are wanted.
    fn set_info(&mut self, size: u64, last_modified_us: i64) -> Option<Range<u64>> {
        self.info = Some((size, last_modified_us));
        let range = match &self.request {
            Request::Head => return None,
            Request::Bytes(None) => 0..size,
            Request::Bytes(Some(range)) => match range.as_range(size) {
                Ok(range) => range,
                Err(e) => {
                    self.invalid_range = Some(Box::new(e));
                    return None;
                }
            },
        };
        // Left uninitialized: the engine fills all of it before reporting success.
        self.data = Vec::with_capacity((range.end - range.start) as usize);
        self.range = range.clone();
        (!range.is_empty()).then_some(range)
    }

    fn finish(self, status: i32) -> Result<Fetched, IoFailure> {
        let message = || {
            self.error
                .clone()
                .unwrap_or_else(|| format!("the engine read failed with status {status}"))
        };
        match status {
            HUDI_IO_OK => {}
            HUDI_IO_NOT_FOUND => return Err(IoFailure::NotFound(message())),
            HUDI_IO_DENIED => return Err(IoFailure::Denied(message())),
            HUDI_IO_HOST_DENIED => return Err(IoFailure::HostDenied(message())),
            HUDI_IO_CHANGED => return Err(IoFailure::Changed(message())),
            _ => return Err(IoFailure::Other(message())),
        }
        if let Some(e) = self.invalid_range {
            return Err(IoFailure::InvalidRange(e));
        }
        let (size, last_modified_us) = self
            .info
            .ok_or_else(|| IoFailure::Other("the engine read reported no file size".into()))?;
        let mut data = self.data;
        if !self.range.is_empty() {
            if !self.handed_out {
                return Err(IoFailure::Other(
                    "the engine read reported success without reading the requested bytes".into(),
                ));
            }
            // SAFETY: the capacity was reserved for exactly this range and handed
            // to the engine, and a read that reports success has written every
            // byte of it.
            unsafe { data.set_len((self.range.end - self.range.start) as usize) };
        }
        Ok(Fetched {
            size,
            last_modified_us,
            version: self.version,
            range: self.range,
            data,
        })
    }
}

/// Report the file's size and modification time (microseconds since the
/// epoch). Returns 1 and fills `offset`, `len` and `buf` when the caller must
/// copy `len` bytes starting at `offset` of the file into `buf`; returns 0 when
/// no bytes are wanted, or when an out-pointer is null, and then a read that
/// wanted bytes fails. `buf` is uninitialized, and the read may report
/// `HUDI_IO_OK` only after writing all `len` bytes.
#[no_mangle]
pub unsafe extern "C" fn hudi_read_sink_set_info(
    sink: *mut HudiReadSink,
    size: u64,
    last_modified_us: i64,
    offset: *mut u64,
    len: *mut usize,
    buf: *mut *mut u8,
) -> i32 {
    let Some(sink) = sink.as_mut() else {
        return 0;
    };
    match sink.set_info(size, last_modified_us) {
        Some(range) if !offset.is_null() && !len.is_null() && !buf.is_null() => {
            *offset = range.start;
            *len = (range.end - range.start) as usize;
            *buf = sink.data.as_mut_ptr();
            sink.handed_out = true;
            1
        }
        _ => 0,
    }
}

/// The size, modification time (microseconds since the epoch) and version tag
/// a listing reported for the file. Returns 1 and fills the out-pointers when
/// there is one; the engine may then open the file without asking the store
/// for them. The tag is empty, and the time 0, when only the file's size is
/// known; the file is then not checked against a version. `tag` points into
/// the sink and stays valid for the read. Returns 0 when there is none or an
/// out-pointer is null.
#[no_mangle]
pub unsafe extern "C" fn hudi_read_sink_hint(
    sink: *const HudiReadSink,
    size: *mut u64,
    last_modified_us: *mut i64,
    tag: *mut *const c_char,
    tag_len: *mut usize,
) -> i32 {
    let Some(hint) = sink.as_ref().and_then(|sink| sink.hint.as_ref()) else {
        return 0;
    };
    if size.is_null() || last_modified_us.is_null() || tag.is_null() || tag_len.is_null() {
        return 0;
    }
    *size = hint.size;
    *last_modified_us = hint.last_modified_us;
    *tag = hint.version.as_ptr() as *const c_char;
    *tag_len = hint.version.len();
    1
}

/// Record the file's version tag (an ETag for S3).
#[no_mangle]
pub unsafe extern "C" fn hudi_read_sink_set_version(
    sink: *mut HudiReadSink,
    tag: *const c_char,
    len: usize,
) {
    if let (Some(sink), false) = (sink.as_mut(), tag.is_null()) {
        let tag = std::slice::from_raw_parts(tag as *const u8, len);
        if !tag.is_empty() {
            sink.version = Some(String::from_utf8_lossy(tag).into_owned());
        }
    }
}

/// Record the message of a failed read.
#[no_mangle]
pub unsafe extern "C" fn hudi_read_sink_set_error(
    sink: *mut HudiReadSink,
    message: *const c_char,
    len: usize,
) {
    if let (Some(sink), false) = (sink.as_mut(), message.is_null()) {
        let message = std::slice::from_raw_parts(message as *const u8, len);
        // The message is length-delimited, so it may carry embedded NULs.
        // Downstream the error text goes through Arrow's FFI conversion,
        // which `CString::new(...).unwrap()`s — an embedded NUL there would
        // abort the host process inside an `extern "C"` callback. Escape
        // them at the single point of entry instead.
        let escaped = String::from_utf8_lossy(message).replace('\0', "\\0");
        sink.error = Some(escaped);
    }
}

const STORE_NAME: &str = "DuckDB";

/// The store root of `url`: the URI prefix that the object paths of the store
/// `object_store` builds for `url` are relative to. It is the scheme and
/// authority, plus the bucket or container when `object_store` takes it from the
/// path.
pub(crate) fn store_root(url: &Url) -> Result<String, String> {
    let (_, store_path) = ObjectStoreScheme::parse(url)
        .map_err(|e| format!("hudi: unsupported table URI {url}: {e}"))?;
    let full_path = Path::from_url_path(url.path())
        .map_err(|e| format!("hudi: invalid table URI path {url}: {e}"))?;
    let authority = &url[..Position::BeforePath];
    if store_path == full_path {
        return Ok(authority.to_string());
    }
    let bucket = full_path
        .parts()
        .next()
        .ok_or_else(|| format!("hudi: table URI {url} has no bucket in its path"))?;
    Ok(format!("{authority}/{}", bucket.as_ref()))
}

/// Reads through the engine's file I/O; everything else through `fallback`.
pub struct DuckDbObjectStore {
    root: String,
    io: Arc<FileIo>,
    fallback: Arc<dyn ObjectStore>,
    hints: Arc<Hints>,
}

impl DuckDbObjectStore {
    pub(crate) fn new(root: String, io: FileIo, fallback: Arc<dyn ObjectStore>) -> Self {
        // A local object path is the absolute path without its leading `/`, so
        // a local table maps to plain paths rather than `file://` URIs.
        let root = if root == "file://" {
            String::new()
        } else {
            root
        };
        // httpfs checks a hinted read against the hint's ETag and fails it when
        // the file has changed; other engine file systems may not.
        let hinted = ["s3://", "s3a://", "gs://"]
            .iter()
            .any(|scheme| root.starts_with(scheme));
        Self {
            root,
            io: Arc::new(io),
            fallback,
            hints: Arc::new(Hints::new(hinted)),
        }
    }

    /// Offer the sizes a plan found for its base files to their reads, so a
    /// read of a file the plan found without listing it (through the metadata
    /// table) skips the engine's metadata request too.
    pub(crate) fn offer_sizes(&self, files: impl IntoIterator<Item = (Path, u64)>) {
        self.hints.record_sizes(files);
    }

    /// The full URI of `location` under the store root.
    fn uri_of(&self, location: &Path) -> object_store::Result<CString> {
        CString::new(format!("{}/{location}", self.root)).map_err(|e| {
            object_store::Error::Generic {
                store: STORE_NAME,
                source: Box::new(e),
            }
        })
    }

    /// Read `location` through the engine, offering what a fresh listing or
    /// plan reported for it. `None` when the file is to be read from the
    /// fallback store instead: a read offered that report found the file
    /// changed before the engine returned anything of it, and the engine may
    /// keep that report for the rest of its query (httpfs's per-query metadata
    /// cache), so a second engine read would fail the same way. Once the engine
    /// has returned part of the file, finding it changed fails the read, since
    /// that part may belong to the earlier version.
    async fn fetch(
        &self,
        location: &Path,
        request: Request,
    ) -> object_store::Result<Option<Fetched>> {
        let hint = match self.hints.lookup(location) {
            Lookup::Bypassed => return Ok(None),
            // A size alone cannot bound a whole, offset or suffix read: a
            // wrong one would cut it short with no error.
            Lookup::Hint(hint) if hint.version.is_empty() && !request.is_bounded() => None,
            Lookup::Hint(hint) => Some(hint),
            Lookup::Unknown => None,
        };
        let hinted = hint.is_some();
        match self.fetch_with(location, request, hint).await {
            Ok(fetched) => {
                self.hints.mark_read(location);
                Ok(Some(fetched))
            }
            Err(IoFailure::Changed(_) | IoFailure::InvalidRange(_))
                if hinted && !self.hints.was_read(location) =>
            {
                self.hints.bypass(location);
                Ok(None)
            }
            Err(failure) => {
                if hinted && matches!(failure, IoFailure::Changed(_)) {
                    self.hints.forget(location);
                }
                Err(to_object_store_error(location, failure))
            }
        }
    }

    async fn fetch_with(
        &self,
        location: &Path,
        request: Request,
        hint: Option<Hint>,
    ) -> Result<Fetched, IoFailure> {
        let uri = self
            .uri_of(location)
            .map_err(|e| IoFailure::Other(e.to_string()))?;
        let io = Arc::clone(&self.io);
        if io.foreground {
            // A foreground read runs on the thread that is driving this
            // future (the statement's own executor thread, via block_on)
            // instead of on a pool: it touches the connection, and must not
            // run on a pool thread that could outlive the statement's
            // teardown (and race the query thread's non-atomic logger swap)
            // or the query itself. It is a synchronous C call, so it only
            // blocks the driving thread until the read completes.
            return io.read(&uri, request, hint);
        }
        // The engine's read blocks, so it runs on a blocking pool rather than
        // on a runtime worker — and on the engine's own pool, not the
        // kernel's: the wrappers that await this read hold kernel blocking
        // threads, and if the read itself needed one of those, both could
        // starve each other. Nothing in `io.read` awaits, so the engine pool
        // never waits back on the kernel's.
        crate::kernel::engine_io()
            .spawn_blocking(move || io.read(&uri, request, hint))
            .await
            .map_err(|e| IoFailure::Other(e.to_string()))?
    }

    fn recording(
        &self,
        listing: BoxStream<'static, object_store::Result<ObjectMeta>>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let hints = Arc::clone(&self.hints);
        listing
            .inspect(move |meta| {
                if let Ok(meta) = meta {
                    hints.record(meta);
                }
            })
            .boxed()
    }

    fn meta(location: &Path, fetched: &Fetched) -> ObjectMeta {
        let last_modified =
            UNIX_EPOCH + Duration::from_micros(fetched.last_modified_us.max(0) as u64);
        ObjectMeta {
            location: location.clone(),
            last_modified: last_modified.into(),
            size: fetched.size,
            e_tag: fetched.version.clone(),
            version: None,
        }
    }
}

/// An engine read the engine was not authorized to make.
#[derive(Debug)]
struct AccessDenied(String);

impl fmt::Display for AccessDenied {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for AccessDenied {}

/// Whether `error` comes from an engine read the engine was not authorized to
/// make.
pub(crate) fn is_engine_access_denied(error: &CoreError) -> bool {
    let error: &(dyn std::error::Error + 'static) = error;
    std::iter::successors(Some(error), |e| e.source()).any(|e| e.is::<AccessDenied>())
}

fn to_object_store_error(location: &Path, failure: IoFailure) -> object_store::Error {
    match failure {
        IoFailure::NotFound(message) => object_store::Error::NotFound {
            path: location.to_string(),
            source: message.into(),
        },
        IoFailure::Denied(message) => object_store::Error::Generic {
            store: STORE_NAME,
            source: Box::new(AccessDenied(format!("{location}: {message}"))),
        },
        // A host denial is an *authorization* failure but NOT the remote
        // credential failure the open-table fallback exists to absorb. Mapped to
        // a plain Generic error (not `AccessDenied`) so `is_engine_access_denied`
        // stays false and the native-I/O fallback is never invoked: bypassing it
        // would run the read through a file system the host explicitly disabled.
        IoFailure::HostDenied(message) => object_store::Error::Generic {
            store: STORE_NAME,
            source: format!("{location}: {message}").into(),
        },
        IoFailure::InvalidRange(source) => object_store::Error::Generic {
            store: STORE_NAME,
            source,
        },
        IoFailure::Changed(message) | IoFailure::Other(message) => object_store::Error::Generic {
            store: STORE_NAME,
            source: format!("{location}: {message}").into(),
        },
    }
}

/// Whether `options` carries a precondition the engine's read cannot check.
fn has_preconditions(options: &GetOptions) -> bool {
    options.if_match.is_some()
        || options.if_none_match.is_some()
        || options.if_modified_since.is_some()
        || options.if_unmodified_since.is_some()
        || options.version.is_some()
}

impl fmt::Debug for DuckDbObjectStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DuckDbObjectStore")
            .field("root", &self.root)
            .field("fallback", &self.fallback)
            .finish()
    }
}

impl fmt::Display for DuckDbObjectStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "DuckDbObjectStore({})", self.root)
    }
}

#[async_trait::async_trait]
impl ObjectStore for DuckDbObjectStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.fallback.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.fallback.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        if has_preconditions(&options) {
            return self.fallback.get_opts(location, options).await;
        }
        let request = if options.head {
            Request::Head
        } else {
            Request::Bytes(options.range.clone())
        };
        let Some(fetched) = self.fetch(location, request).await? else {
            return self.fallback.get_opts(location, options).await;
        };
        let meta = Self::meta(location, &fetched);
        let range = fetched.range.clone();
        let bytes = Bytes::from(fetched.data);
        Ok(GetResult {
            payload: GetResultPayload::Stream(stream::once(async move { Ok(bytes) }).boxed()),
            meta,
            range,
            attributes: Attributes::default(),
        })
    }

    async fn get_ranges(
        &self,
        location: &Path,
        ranges: &[Range<u64>],
    ) -> object_store::Result<Vec<Bytes>> {
        // Coalesced the way object_store's default does for hudi-rs's own
        // stores: one engine read per merged range, the requested ranges sliced
        // out of it without copying.
        object_store::coalesce_ranges(
            ranges,
            |range| async move {
                if range.is_empty() {
                    return Ok(Bytes::new());
                }
                let request = Request::Bytes(Some(GetRange::Bounded(range.clone())));
                match self.fetch(location, request).await? {
                    Some(fetched) => Ok(Bytes::from(fetched.data)),
                    None => self.fallback.get_range(location, range).await,
                }
            },
            object_store::OBJECT_STORE_COALESCE_DEFAULT,
        )
        .await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.fallback.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.recording(self.fallback.list(prefix))
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.recording(self.fallback.list_with_offset(prefix, offset))
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        let listed = self.fallback.list_with_delimiter(prefix).await?;
        listed
            .objects
            .iter()
            .for_each(|meta| self.hints.record(meta));
        Ok(listed)
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.fallback.copy_opts(from, to, options).await
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use hudi::object_store::memory::InMemory;
    use hudi::object_store::ObjectStoreExt;
    use std::collections::HashMap;
    use std::ffi::CStr;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Mutex;

    /// Serves reads from a map of URI to bytes, or from the local file system
    /// for `file://` URIs it does not hold, and records what it was asked.
    #[derive(Default)]
    pub(crate) struct MockIo {
        pub files: HashMap<String, Vec<u8>>,
        pub errors: HashMap<String, String>,
        pub denied: HashMap<String, String>,
        pub missing: Vec<String>,
        pub uris: Mutex<Vec<String>>,
        pub released: Arc<AtomicUsize>,
        /// Fail a read of these URIs that comes with a hint, as a conditional
        /// read of a file changed since its listing would.
        pub changed: Vec<String>,
        /// Hinted reads of a `changed` URI that succeed before the change.
        pub changed_after: usize,
        /// The hint each read came with: size, modification time and tag.
        pub hints: Mutex<Vec<Option<(u64, i64, String)>>>,
    }

    unsafe extern "C" fn mock_read(
        ctx: *mut c_void,
        uri: *const c_char,
        sink: *mut HudiReadSink,
    ) -> i32 {
        let io = &*(ctx as *const MockIo);
        let uri = CStr::from_ptr(uri).to_str().unwrap().to_string();
        let earlier_reads = {
            let mut uris = io.uris.lock().unwrap();
            uris.push(uri.clone());
            uris.iter().filter(|u| **u == uri).count() - 1
        };
        let (mut size, mut modified, mut tag, mut tag_len) = (0, 0, std::ptr::null(), 0);
        let hint = (hudi_read_sink_hint(sink, &mut size, &mut modified, &mut tag, &mut tag_len)
            == 1)
            .then(|| {
                let tag = std::slice::from_raw_parts(tag as *const u8, tag_len);
                (size, modified, String::from_utf8(tag.to_vec()).unwrap())
            });
        let hinted = hint.is_some();
        io.hints.lock().unwrap().push(hint);
        if hinted && io.changed.contains(&uri) && earlier_reads >= io.changed_after {
            let message = "precondition failed";
            hudi_read_sink_set_error(sink, message.as_ptr() as *const c_char, message.len());
            return HUDI_IO_CHANGED;
        }
        if let Some(message) = io.errors.get(&uri) {
            hudi_read_sink_set_error(sink, message.as_ptr() as *const c_char, message.len());
            return HUDI_IO_ERROR;
        }
        if let Some(message) = io.denied.get(&uri) {
            hudi_read_sink_set_error(sink, message.as_ptr() as *const c_char, message.len());
            return HUDI_IO_DENIED;
        }
        let local;
        let data = match io.files.get(&uri) {
            Some(data) => data,
            None => match (uri.starts_with('/') && !io.missing.contains(&uri))
                .then(|| std::fs::read(&uri))
            {
                Some(Ok(bytes)) => {
                    local = bytes;
                    &local
                }
                _ => {
                    let message = format!("no such file {uri}");
                    hudi_read_sink_set_error(
                        sink,
                        message.as_ptr() as *const c_char,
                        message.len(),
                    );
                    return HUDI_IO_NOT_FOUND;
                }
            },
        };
        let tag = "tag-1";
        hudi_read_sink_set_version(sink, tag.as_ptr() as *const c_char, tag.len());
        let (mut offset, mut len, mut buf) = (0u64, 0usize, std::ptr::null_mut());
        if hudi_read_sink_set_info(
            sink,
            data.len() as u64,
            1_000_000,
            &mut offset,
            &mut len,
            &mut buf,
        ) == 1
        {
            let start = offset as usize;
            std::ptr::copy_nonoverlapping(data[start..start + len].as_ptr(), buf, len);
        }
        HUDI_IO_OK
    }

    unsafe extern "C" fn mock_release(ctx: *mut c_void) {
        let io = Box::from_raw(ctx as *mut MockIo);
        io.released.fetch_add(1, Ordering::SeqCst);
    }

    /// A `HudiFileIo` over `mock`, which it owns until released. The returned
    /// pointer stays valid until then.
    pub(crate) fn mock_file_io(mock: MockIo) -> (HudiFileIo, *const MockIo) {
        let ptr = Box::into_raw(Box::new(mock));
        (
            HudiFileIo {
                ctx: ptr as *mut c_void,
                read: Some(mock_read),
                release: Some(mock_release),
                foreground: false,
            },
            ptr,
        )
    }

    fn store_over(mock: MockIo, root: &str) -> (DuckDbObjectStore, *const MockIo) {
        let (io, ptr) = mock_file_io(mock);
        let io = unsafe { FileIo::take(&io) }.unwrap();
        (
            DuckDbObjectStore::new(root.to_string(), io, Arc::new(InMemory::new())),
            ptr,
        )
    }

    fn root_of(uri: &str) -> String {
        store_root(&Url::parse(uri).unwrap()).unwrap()
    }

    #[test]
    fn store_root_matches_the_object_paths_of_each_scheme() {
        assert_eq!(root_of("s3://bucket/a/b"), "s3://bucket");
        assert_eq!(root_of("s3a://bucket/a/b"), "s3a://bucket");
        assert_eq!(root_of("gs://bucket/a"), "gs://bucket");
        assert_eq!(root_of("az://container/a/b"), "az://container");
        assert_eq!(root_of("file:///tmp/t"), "file://");
        assert_eq!(
            root_of("https://acct.blob.core.windows.net/container/a/b"),
            "https://acct.blob.core.windows.net/container"
        );
        assert!(store_root(&Url::parse("unknown://host/a").unwrap()).is_err());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn reads_map_object_paths_to_uris_under_the_root() {
        let mut mock = MockIo::default();
        mock.files.insert(
            "s3://bucket/warehouse/t1/.hoodie/hoodie.properties".into(),
            b"0123456789".to_vec(),
        );
        let (store, mock) = store_over(mock, &root_of("s3://bucket/warehouse/t1"));
        let path = Path::from("warehouse/t1/.hoodie/hoodie.properties");

        let all = store.get(&path).await.unwrap();
        assert_eq!(all.meta.size, 10);
        assert_eq!(all.meta.e_tag.as_deref(), Some("tag-1"));
        assert_eq!(all.range, 0..10);
        assert_eq!(all.bytes().await.unwrap().as_ref(), b"0123456789");

        assert_eq!(store.get_range(&path, 2..5).await.unwrap().as_ref(), b"234");
        let suffix = store
            .get_opts(
                &path,
                GetOptions::new().with_range(Some(GetRange::Suffix(3))),
            )
            .await
            .unwrap();
        assert_eq!(suffix.range, 7..10);
        assert_eq!(suffix.bytes().await.unwrap().as_ref(), b"789");
        let ranges = store.get_ranges(&path, &[0..2, 8..10, 4..4]).await.unwrap();
        assert_eq!(
            ranges,
            vec![Bytes::from("01"), Bytes::from("89"), Bytes::new()]
        );
        let head = store.head(&path).await.unwrap();
        assert_eq!(head.size, 10);
        assert_eq!(head.location, path);

        let uris = unsafe { &*mock }.uris.lock().unwrap().clone();
        assert_eq!(
            uris.len(),
            5,
            "one engine read per get and head, one for the coalesced ranges: {uris:?}"
        );
        assert!(uris
            .iter()
            .all(|u| u == "s3://bucket/warehouse/t1/.hoodie/hoodie.properties"));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn get_ranges_reads_each_coalesced_range_once() {
        let data: Vec<u8> = (0..3 * 1024 * 1024).map(|i| (i % 251) as u8).collect();
        let mut mock = MockIo::default();
        mock.files.insert("s3://bucket/t/f".into(), data.clone());
        let (store, mock) = store_over(mock, "s3://bucket");
        let ranges = [0..10, 100..110, 2_500_000..2_500_010, 50..50];

        let got = store.get_ranges(&Path::from("t/f"), &ranges).await.unwrap();

        for (range, bytes) in ranges.iter().zip(&got) {
            assert_eq!(
                bytes.as_ref(),
                &data[range.start as usize..range.end as usize]
            );
        }
        let reads = unsafe { &*mock }.uris.lock().unwrap().len();
        assert_eq!(reads, 2, "ranges within 1 MiB share one read");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_local_root_maps_object_paths_to_plain_paths() {
        let mut mock = MockIo::default();
        mock.files.insert("/tmp/t/f".into(), b"abc".to_vec());
        let (store, mock) = store_over(mock, &root_of("file:///tmp/t"));
        let got = store.get(&Path::from("tmp/t/f")).await.unwrap();
        assert_eq!(got.bytes().await.unwrap().as_ref(), b"abc");
        assert_eq!(*unsafe { &*mock }.uris.lock().unwrap(), vec!["/tmp/t/f"]);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_embedded_nul_in_an_engine_error_is_escaped() {
        let mut mock = MockIo::default();
        mock.errors
            .insert("s3://bucket/t/broken".into(), "boom\0secret".into());
        let (store, _) = store_over(mock, "s3://bucket");

        // The error text later passes through Arrow's FFI conversion, which
        // CString::new(...).unwrap()s — the sink must escape NULs at entry.
        let err = store.get(&Path::from("t/broken")).await.unwrap_err();
        let text = err.to_string();
        assert!(text.contains("boom\\0secret"), "{text:?}");
        assert!(!text.contains('\0'), "{text:?}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn engine_failures_map_to_object_store_errors() {
        let mut mock = MockIo::default();
        mock.files
            .insert("s3://bucket/t/small".into(), b"abc".to_vec());
        mock.errors
            .insert("s3://bucket/t/unavailable".into(), "HTTP 503".into());
        mock.denied
            .insert("s3://bucket/t/denied".into(), "HTTP 403 Forbidden".into());
        let (store, _) = store_over(mock, "s3://bucket");

        let missing = store.get(&Path::from("t/missing")).await.unwrap_err();
        assert!(
            matches!(&missing, object_store::Error::NotFound { path, .. } if path == "t/missing"),
            "{missing:?}"
        );
        let missing_head = store.head(&Path::from("t/missing")).await.unwrap_err();
        assert!(matches!(missing_head, object_store::Error::NotFound { .. }));

        let is_denied = |e: &object_store::Error| {
            std::error::Error::source(e).is_some_and(|s| s.is::<AccessDenied>())
        };
        let unavailable = store.get(&Path::from("t/unavailable")).await.unwrap_err();
        assert!(
            matches!(
                unavailable,
                object_store::Error::Generic {
                    store: STORE_NAME,
                    ..
                }
            ),
            "{unavailable:?}"
        );
        assert!(!is_denied(&unavailable), "{unavailable:?}");
        assert!(
            unavailable.to_string().contains("HTTP 503"),
            "{unavailable}"
        );
        assert!(
            unavailable.to_string().contains("t/unavailable"),
            "{unavailable}"
        );

        let denied = store.get(&Path::from("t/denied")).await.unwrap_err();
        assert!(is_denied(&denied), "{denied:?}");
        assert!(
            denied.to_string().contains("HTTP 403 Forbidden"),
            "{denied}"
        );
        assert!(denied.to_string().contains("t/denied"), "{denied}");

        let past_end = store
            .get_range(&Path::from("t/small"), 5..8)
            .await
            .unwrap_err();
        assert!(
            matches!(
                past_end,
                object_store::Error::Generic {
                    store: STORE_NAME,
                    ..
                }
            ),
            "{past_end:?}"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn listing_and_writes_go_to_the_fallback() {
        let (store, mock) = store_over(MockIo::default(), "s3://bucket");
        let path = Path::from("t/written");
        store.put(&path, Bytes::from("xyz").into()).await.unwrap();
        let listed = store
            .list_with_delimiter(Some(&Path::from("t")))
            .await
            .unwrap();
        assert_eq!(listed.objects.len(), 1);
        store.delete(&path).await.unwrap();
        assert!(unsafe { &*mock }.uris.lock().unwrap().is_empty());
    }

    #[test]
    fn a_read_reporting_success_without_taking_the_buffer_fails() {
        let null = std::ptr::null_mut();
        let (mut offset, mut len) = (0u64, 0usize);
        let mut sink = HudiReadSink::new(Request::Bytes(None), None);
        let taken =
            unsafe { hudi_read_sink_set_info(&mut sink, 10, 0, &mut offset, &mut len, null) };
        assert_eq!(taken, 0);
        let failure = sink.finish(HUDI_IO_OK).unwrap_err();
        assert!(
            matches!(&failure, IoFailure::Other(m) if m.contains("without reading")),
            "{failure:?}"
        );

        let mut sink = HudiReadSink::new(Request::Bytes(Some(GetRange::Bounded(2..4))), None);
        let taken = unsafe {
            hudi_read_sink_set_info(&mut sink, 10, 0, null.cast(), null.cast(), null.cast())
        };
        assert_eq!(taken, 0);
        assert!(sink.finish(HUDI_IO_OK).is_err());

        // A read that wants no bytes succeeds without taking the buffer.
        for (request, size) in [(Request::Head, 10), (Request::Bytes(None), 0)] {
            let mut sink = HudiReadSink::new(request, None);
            let taken = unsafe {
                hudi_read_sink_set_info(&mut sink, size, 0, null.cast(), null.cast(), null.cast())
            };
            assert_eq!(taken, 0);
            let fetched = sink.finish(HUDI_IO_OK).unwrap();
            assert_eq!(fetched.size, size);
            assert!(fetched.data.is_empty());
        }
    }

    #[test]
    fn the_context_is_released_once_on_drop_and_without_a_read_callback() {
        let released = Arc::new(AtomicUsize::new(0));
        let mock = MockIo {
            released: Arc::clone(&released),
            ..Default::default()
        };
        let (store, _) = store_over(mock, "s3://bucket");
        drop(store);
        assert_eq!(released.load(Ordering::SeqCst), 1);

        let released = Arc::new(AtomicUsize::new(0));
        let (mut io, _) = mock_file_io(MockIo {
            released: Arc::clone(&released),
            ..Default::default()
        });
        io.read = None;
        assert!(unsafe { FileIo::take(&io) }.is_err());
        assert_eq!(released.load(Ordering::SeqCst), 1);
    }

    /// A store over `mock` whose listings come from an in-memory store holding
    /// `files`, under the root `s3://bucket`.
    async fn listed_store(
        mock: MockIo,
        files: &[(&str, &[u8])],
    ) -> (DuckDbObjectStore, *const MockIo, Vec<ObjectMeta>) {
        let listing = Arc::new(InMemory::new());
        for (path, data) in files {
            listing
                .put(&Path::from(*path), data.to_vec().into())
                .await
                .unwrap();
        }
        let metas = listing.list(None).map(Result::unwrap).collect().await;
        let (io, ptr) = mock_file_io(mock);
        let io = unsafe { FileIo::take(&io) }.unwrap();
        (
            DuckDbObjectStore::new("s3://bucket".into(), io, listing),
            ptr,
            metas,
        )
    }

    fn expected_hint(meta: &ObjectMeta) -> Option<(u64, i64, String)> {
        Some((
            meta.size,
            meta.last_modified.timestamp_micros(),
            meta.e_tag.clone().unwrap(),
        ))
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_listed_file_is_read_with_what_its_listing_reported() {
        let mut mock = MockIo::default();
        mock.files
            .insert("s3://bucket/t/a".into(), b"aaaa".to_vec());
        mock.files.insert("s3://bucket/t/b".into(), b"bb".to_vec());
        mock.files.insert("s3://bucket/u/c".into(), b"c".to_vec());
        let (store, mock, metas) = listed_store(mock, &[("t/a", b"aaaa"), ("t/b", b"bb")]).await;

        // Not listed yet: read without a hint.
        store.get(&Path::from("t/a")).await.unwrap();
        let listed: Vec<_> = store
            .list(Some(&Path::from("t")))
            .map(Result::unwrap)
            .collect()
            .await;
        assert_eq!(listed.len(), 2);
        store.get(&Path::from("t/a")).await.unwrap();
        store.get_range(&Path::from("t/b"), 0..1).await.unwrap();
        // Never listed.
        store.get(&Path::from("u/c")).await.unwrap();

        let meta = |path: &str| metas.iter().find(|m| m.location.as_ref() == path).unwrap();
        let hints = unsafe { &*mock }.hints.lock().unwrap().clone();
        assert_eq!(
            hints,
            vec![
                None,
                expected_hint(meta("t/a")),
                expected_hint(meta("t/b")),
                None
            ]
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_delimited_listing_also_offers_its_files() {
        let mut mock = MockIo::default();
        mock.files
            .insert("s3://bucket/t/a".into(), b"aaaa".to_vec());
        let (store, mock, metas) = listed_store(mock, &[("t/a", b"aaaa"), ("t/d/x", b"x")]).await;

        let listed = store
            .list_with_delimiter(Some(&Path::from("t")))
            .await
            .unwrap();
        assert_eq!(listed.objects.len(), 1);
        store.get(&Path::from("t/a")).await.unwrap();

        let hints = unsafe { &*mock }.hints.lock().unwrap().clone();
        let meta = metas.iter().find(|m| m.location.as_ref() == "t/a").unwrap();
        assert_eq!(hints, vec![expected_hint(meta)]);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_planned_file_is_read_with_the_size_its_plan_found() {
        let mut mock = MockIo::default();
        mock.files
            .insert("s3://bucket/t/a".into(), b"aaaa".to_vec());
        mock.files.insert("s3://bucket/t/b".into(), b"bb".to_vec());
        mock.files.insert(
            "s3://bucket/t/.hoodie/hoodie.properties".into(),
            b"p".to_vec(),
        );
        let (store, mock, metas) = listed_store(mock, &[("t/b", b"bb")]).await;
        let _: Vec<_> = store.list(None).collect().await;

        store.offer_sizes([
            (Path::from("t/a"), 4),
            (Path::from("t/b"), 9),
            (Path::from("t/.hoodie/hoodie.properties"), 1),
        ]);
        store.get_range(&Path::from("t/a"), 0..2).await.unwrap();
        store.get_range(&Path::from("t/b"), 0..1).await.unwrap();
        store
            .get_range(&Path::from("t/.hoodie/hoodie.properties"), 0..1)
            .await
            .unwrap();

        // A size alone carries no version; a fresh listing's fuller report
        // stays; a file rewritten in place is never offered one.
        let hints = unsafe { &*mock }.hints.lock().unwrap().clone();
        assert_eq!(
            hints,
            vec![Some((4, 0, String::new())), expected_hint(&metas[0]), None]
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_planned_size_is_offered_only_to_reads_it_bounds() {
        let mut mock = MockIo::default();
        mock.files
            .insert("s3://bucket/t/a".into(), b"0123456789".to_vec());
        let (store, mock, _) = listed_store(mock, &[]).await;

        store.offer_sizes([(Path::from("t/a"), 4)]);
        let location = Path::from("t/a");
        store.head(&location).await.unwrap();
        let range = GetOptions::new().with_range(Some(GetRange::Bounded(0..2)));
        store.get_opts(&location, range).await.unwrap();
        let whole = store.get(&location).await.unwrap();
        assert_eq!(whole.bytes().await.unwrap().as_ref(), b"0123456789");
        for range in [GetRange::Offset(2), GetRange::Suffix(3)] {
            let options = GetOptions::new().with_range(Some(range));
            store.get_opts(&location, options).await.unwrap();
        }

        let sized = Some((4, 0, String::new()));
        let hints = unsafe { &*mock }.hints.lock().unwrap().clone();
        assert_eq!(hints, vec![sized.clone(), sized, None, None, None]);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_planned_file_whose_size_is_rejected_is_read_from_the_fallback_store() {
        let mut mock = MockIo::default();
        mock.files
            .insert("s3://bucket/t/a".into(), b"AAAA".to_vec());
        mock.changed.push("s3://bucket/t/a".into());
        let (store, mock, _) = listed_store(mock, &[("t/a", b"aaaa")]).await;

        // A first engine read past the file's end fails as changed, as
        // httpfs's 416 does, and the fallback store serves it.
        store.offer_sizes([(Path::from("t/a"), 9)]);
        let read = store.get_range(&Path::from("t/a"), 0..4).await.unwrap();
        assert_eq!(read.as_ref(), b"aaaa");
        store.get_range(&Path::from("t/a"), 0..4).await.unwrap();

        let hints = unsafe { &*mock }.hints.lock().unwrap().clone();
        assert_eq!(hints, vec![Some((9, 0, String::new()))]);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_file_changed_since_its_listing_is_read_from_the_fallback_store() {
        let mut mock = MockIo::default();
        mock.files
            .insert("s3://bucket/t/a".into(), b"AAAA".to_vec());
        mock.changed.push("s3://bucket/t/a".into());
        let (store, mock, metas) = listed_store(mock, &[("t/a", b"aaaa")]).await;
        let _: Vec<_> = store.list(None).collect().await;

        // The engine's hinted read fails; the fallback store serves this read
        // and the later ones, which never reach the engine again.
        let read = store.get(&Path::from("t/a")).await.unwrap();
        assert_eq!(read.bytes().await.unwrap().as_ref(), b"aaaa");
        let ranges = store
            .get_ranges(&Path::from("t/a"), &[0..2, 3..4])
            .await
            .unwrap();
        assert_eq!(ranges, vec![Bytes::from("aa"), Bytes::from("a")]);
        let _: Vec<_> = store.list(None).collect().await;
        store.get(&Path::from("t/a")).await.unwrap();

        let hints = unsafe { &*mock }.hints.lock().unwrap().clone();
        assert_eq!(hints, vec![expected_hint(&metas[0])]);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_file_that_changes_after_a_hinted_read_fails_the_read() {
        let mut mock = MockIo::default();
        mock.files
            .insert("s3://bucket/t/a".into(), b"aaaa".to_vec());
        mock.changed.push("s3://bucket/t/a".into());
        mock.changed_after = 1;
        let (store, mock, metas) = listed_store(mock, &[("t/a", b"aaaa")]).await;
        let _: Vec<_> = store.list(None).collect().await;

        // The first piece came from the listed version, so the second must not
        // come from whatever the fallback store now holds.
        store.get_range(&Path::from("t/a"), 0..2).await.unwrap();
        let err = store.get_range(&Path::from("t/a"), 2..4).await.unwrap_err();
        assert!(err.to_string().contains("precondition failed"), "{err}");
        // The hint is dropped, so the next read asks the engine without one.
        store.get(&Path::from("t/a")).await.unwrap();

        let hints = unsafe { &*mock }.hints.lock().unwrap().clone();
        let hint = expected_hint(&metas[0]);
        assert_eq!(hints, vec![hint.clone(), hint, None]);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_file_read_before_its_listing_that_then_changes_fails_the_read() {
        let mut mock = MockIo::default();
        mock.files
            .insert("s3://bucket/t/a".into(), b"aaaa".to_vec());
        mock.changed.push("s3://bucket/t/a".into());
        mock.changed_after = 1;
        let (store, mock, metas) = listed_store(mock, &[("t/a", b"aaaa")]).await;

        store.get_range(&Path::from("t/a"), 0..2).await.unwrap();
        // A second listing does not make a later read the first.
        for _ in 0..2 {
            let _: Vec<_> = store.list(None).collect().await;
        }
        let err = store.get_range(&Path::from("t/a"), 2..4).await.unwrap_err();
        assert!(err.to_string().contains("precondition failed"), "{err}");

        let hints = unsafe { &*mock }.hints.lock().unwrap().clone();
        assert_eq!(hints, vec![None, expected_hint(&metas[0])]);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_hinted_read_that_fails_otherwise_is_not_retried_elsewhere() {
        let mut mock = MockIo::default();
        mock.errors
            .insert("s3://bucket/t/a".into(), "503 slow down".into());
        let (store, mock, metas) = listed_store(mock, &[("t/a", b"aaaa")]).await;
        let _: Vec<_> = store.list(None).collect().await;

        for _ in 0..2 {
            let err = store.get(&Path::from("t/a")).await.unwrap_err();
            assert!(err.to_string().contains("503 slow down"), "{err}");
        }

        let hints = unsafe { &*mock }.hints.lock().unwrap().clone();
        let hint = expected_hint(&metas[0]);
        assert_eq!(hints, vec![hint.clone(), hint]);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn only_stores_whose_engine_reads_check_the_tag_are_offered_hints() {
        for (root, offered) in [
            ("s3://bucket", true),
            ("s3a://bucket", true),
            ("gs://bucket", true),
            ("az://container", false),
            ("abfss://container@account.dfs.core.windows.net", false),
            ("file://", false),
        ] {
            let listing = Arc::new(InMemory::new());
            listing
                .put(&Path::from("t/a"), b"aaaa".to_vec().into())
                .await
                .unwrap();
            let (io, _) = mock_file_io(MockIo::default());
            let io = unsafe { FileIo::take(&io) }.unwrap();
            let store = DuckDbObjectStore::new(root.into(), io, listing);
            let _: Vec<_> = store.list(None).collect().await;
            let hinted = matches!(store.hints.lookup(&Path::from("t/a")), Lookup::Hint(_));
            assert_eq!(hinted, offered, "{root}");
        }
    }

    #[test]
    fn only_files_hudi_writes_once_are_hinted() {
        for (path, once) in [
            ("t/p=1/f1_0-1-1_20240101.parquet", true),
            ("t/p=1/.f1_20240101.log.1_0-1-1", false),
            ("t/.hoodie/20240418173551906.commit", true),
            (
                "t/.hoodie/timeline/20240418173551906_20240418173552000.commit",
                true,
            ),
            (
                "t/.hoodie/metadata/files/files-0000-0_0-6-5_00000000000000000.hfile",
                true,
            ),
            (
                "t/.hoodie/metadata/files/.files-0000-0_00000000000000000.log.1_0-0-0",
                true,
            ),
            ("t/.hoodie/hoodie.properties", false),
            ("t/.hoodie/hoodie.properties.backup", false),
            ("t/.hoodie/timeline/history/_version_", false),
            ("t/.hoodie/metadata/.hoodie/hoodie.properties", false),
            ("t/.hoodie/.aux/ckp_meta/x", false),
        ] {
            assert_eq!(written_once(&Path::from(path)), once, "{path}");
        }
    }

    #[test]
    fn hints_expire_and_start_over_past_the_cap() {
        let hints = Hints::new(true);
        let meta = |i: usize| ObjectMeta {
            location: Path::from(format!("f{i}")),
            last_modified: Default::default(),
            size: 1,
            e_tag: Some("\"t\"".into()),
            version: None,
        };
        let hinted = |hints: &Hints, i: usize| {
            matches!(hints.lookup(&Path::from(format!("f{i}"))), Lookup::Hint(_))
        };
        hints.record(&ObjectMeta {
            e_tag: None,
            ..meta(0)
        });
        assert!(!hinted(&hints, 0), "no tag, no hint");

        for i in 0..MAX_HINTS {
            hints.record(&meta(i));
        }
        assert!(hinted(&hints, 0));
        hints.record(&meta(MAX_HINTS));
        assert!(!hinted(&hints, 0));
        assert!(hinted(&hints, MAX_HINTS));

        let later = Instant::now() + HINT_TTL;
        let last = Path::from(format!("f{MAX_HINTS}"));
        assert_eq!(hints.lookup_at(&last, later), Lookup::Unknown);
        assert!(!hinted(&hints, MAX_HINTS), "an expired hint is dropped");
    }
}
