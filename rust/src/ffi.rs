//! The C ABI the C++ extension calls. Conventions: every function that can fail
//! returns 0 on success and non-zero on failure, with the message available from
//! `hudi_last_error()` on the same thread until the next call; every handle has
//! an explicit free; Arrow data crosses as C Data Interface structs; a panic in
//! the kernel is caught and reported as an error, never unwound into DuckDB.
//!
//! Every `unsafe extern "C"` function takes raw pointers from C++: a handle
//! this library returned and has not freed, NUL-terminated strings, arrays of
//! the stated length, and an out pointer to writable memory of the right type.
#![allow(clippy::missing_safety_doc)]

use std::cell::RefCell;
use std::ffi::{c_char, CStr, CString};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

use arrow::array::RecordBatchReader;
use arrow::datatypes::{Schema, SchemaRef};
use arrow::error::ArrowError;
use arrow::ffi::FFI_ArrowSchema;
use arrow::ffi_stream::FFI_ArrowArrayStream;
use arrow::record_batch::{RecordBatch, RecordBatchIterator};
use futures::stream::{BoxStream, StreamExt};
use tokio::sync::Semaphore;
use tokio::task::{JoinError, JoinHandle};

use crate::kernel::{self, FilterSpec, HudiQueryArgs, OpenedTable, ScanPlan, TimelineMarker};

thread_local! {
    static LAST_ERROR: RefCell<Option<CString>> = const { RefCell::new(None) };
}

fn set_last_error(message: String) {
    let c = CString::new(message.replace('\0', "\\0"))
        .unwrap_or_else(|_| CString::new("hudi: error message not representable").unwrap());
    LAST_ERROR.with(|e| *e.borrow_mut() = Some(c));
}

/// The message of the last failed call on this thread, or null. Valid until
/// the next call into this library on the same thread.
#[no_mangle]
pub extern "C" fn hudi_last_error() -> *const c_char {
    LAST_ERROR.with(|e| e.borrow().as_ref().map_or(std::ptr::null(), |c| c.as_ptr()))
}

fn panic_message(payload: &Box<dyn std::any::Any + Send>) -> String {
    payload
        .downcast_ref::<&str>()
        .map(|s| s.to_string())
        .or_else(|| payload.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "unknown panic".to_string())
}

/// Run `body` under a panic guard, mapping its outcome to the C return code.
fn guarded(body: impl FnOnce() -> Result<(), String>) -> i32 {
    let outcome =
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(body)).unwrap_or_else(|payload| {
            Err(format!("hudi: internal error: {}", panic_message(&payload)))
        });
    match outcome {
        Ok(()) => {
            LAST_ERROR.with(|e| *e.borrow_mut() = None);
            0
        }
        Err(message) => {
            set_last_error(message);
            1
        }
    }
}

unsafe fn required_str<'a>(ptr: *const c_char, what: &str) -> Result<&'a str, String> {
    if ptr.is_null() {
        return Err(format!("hudi: {what} is null"));
    }
    CStr::from_ptr(ptr)
        .to_str()
        .map_err(|e| format!("hudi: {what} is not valid UTF-8: {e}"))
}

/// `from_raw_parts` without the null pointer a zero-length C array may carry.
unsafe fn optional_slice<'a, T>(ptr: *const T, len: usize) -> &'a [T] {
    if len == 0 || ptr.is_null() {
        &[]
    } else {
        std::slice::from_raw_parts(ptr, len)
    }
}

unsafe fn optional_string(ptr: *const c_char, what: &str) -> Result<Option<String>, String> {
    if ptr.is_null() {
        Ok(None)
    } else {
        required_str(ptr, what).map(|s| Some(s.to_string()))
    }
}

/// An opened table, its declared read schema, and the uri it was opened from.
pub struct HudiTable {
    uri: String,
    // Shared with the plans made in the background, which may outlive the
    // handle.
    opened: Arc<OpenedTable>,
    schema: SchemaRef,
    // Built by the first freshness check, so only a cached table pays for it.
    marker: OnceLock<TimelineMarker>,
}

/// A planned scan over one table.
pub struct HudiPlan {
    plan: ScanPlan,
    schema: SchemaRef,
}

#[allow(dead_code)]
fn assert_handles_are_thread_safe() {
    fn check<T: Send + Sync>() {}
    check::<HudiTable>();
    check::<HudiPlan>();
    check::<HudiPendingPlan>();
}

/// Open the Hudi table at `uri`. `hudi_options` is the `k=v; k2=v2` string of
/// the `hudi_option` parameter, or null.
#[no_mangle]
pub unsafe extern "C" fn hudi_table_open(
    uri: *const c_char,
    hudi_options: *const c_char,
    out: *mut *mut HudiTable,
) -> i32 {
    guarded(|| {
        if out.is_null() {
            return Err("hudi_table_open: out is null".into());
        }
        let uri = required_str(uri, "table uri")?.to_string();
        let hudi_options = optional_string(hudi_options, "hudi_option")?;
        let opened = kernel::open_table(&uri, hudi_options)?;
        let schema =
            kernel::read_schema(&opened.table).map_err(|e| format!("{e} (table {uri})"))?;
        *out = Box::into_raw(Box::new(HudiTable {
            uri,
            opened: Arc::new(opened),
            schema,
            marker: OnceLock::new(),
        }));
        Ok(())
    })
}

#[no_mangle]
pub unsafe extern "C" fn hudi_table_free(table: *mut HudiTable) {
    if !table.is_null() {
        drop(Box::from_raw(table));
    }
}

/// Write 1 into `out` when the table still matches its timeline in storage,
/// 0 when the timeline changed and the table has to be opened again.
#[no_mangle]
pub unsafe extern "C" fn hudi_table_is_current(table: *const HudiTable, out: *mut i32) -> i32 {
    guarded(|| {
        let table = table
            .as_ref()
            .ok_or("hudi_table_is_current: table is null")?;
        let out = out.as_mut().ok_or("hudi_table_is_current: out is null")?;
        let marker = match table.marker.get() {
            Some(marker) => marker,
            None => {
                let marker = TimelineMarker::new(&table.opened.table)?;
                table.marker.get_or_init(|| marker)
            }
        };
        let current = marker
            .is_current(&table.opened.table)
            .map_err(|e| format!("{e} (table {})", table.uri))?;
        *out = i32::from(current);
        Ok(())
    })
}

/// Export the table's read schema into `out`, an `ArrowSchema`.
#[no_mangle]
pub unsafe extern "C" fn hudi_table_schema(
    table: *const HudiTable,
    out: *mut std::ffi::c_void,
) -> i32 {
    guarded(|| {
        let table = table.as_ref().ok_or("hudi_table_schema: table is null")?;
        if out.is_null() {
            return Err("hudi_table_schema: out is null".into());
        }
        let exported = FFI_ArrowSchema::try_from(table.schema.as_ref())
            .map_err(|e| format!("hudi: cannot export schema: {e}"))?;
        std::ptr::write(out as *mut FFI_ArrowSchema, exported);
        Ok(())
    })
}

/// `kind` 0: the `hudi_info` summary line; 1: the `hudi_files` listing, one
/// slice per line. Free the result with `hudi_string_free`.
#[no_mangle]
pub unsafe extern "C" fn hudi_table_describe(
    table: *const HudiTable,
    kind: i32,
    out: *mut *mut c_char,
) -> i32 {
    guarded(|| {
        let table = table.as_ref().ok_or("hudi_table_describe: table is null")?;
        if out.is_null() {
            return Err("hudi_table_describe: out is null".into());
        }
        let (info, files) = kernel::table_metadata(&table.uri, &table.opened.table)?;
        let text = match kind {
            0 => info,
            1 => files.join("\n"),
            other => return Err(format!("hudi_table_describe: unknown kind {other}")),
        };
        let c = CString::new(text.replace('\0', "\\0")).map_err(|e| format!("hudi: {e}"))?;
        *out = c.into_raw();
        Ok(())
    })
}

#[no_mangle]
pub unsafe extern "C" fn hudi_string_free(s: *mut c_char) {
    if !s.is_null() {
        drop(CString::from_raw(s));
    }
}

/// Hand `reader` to the caller as an `ArrowArrayStream` written into `out`.
unsafe fn export_stream(out: *mut std::ffi::c_void, reader: Box<dyn RecordBatchReader + Send>) {
    std::ptr::write(
        out as *mut FFI_ArrowArrayStream,
        FFI_ArrowArrayStream::new(reader),
    );
}

fn batches_reader(
    batches: Vec<RecordBatch>,
    schema: SchemaRef,
) -> Box<dyn RecordBatchReader + Send> {
    Box::new(RecordBatchIterator::new(
        batches.into_iter().map(Ok),
        schema,
    ))
}

/// `kind` 0: `hudi_mdt` (the files index); 1: `hudi_commits` (the timeline);
/// 2: `hudi_stats` (per file column statistics). Writes an `ArrowArrayStream`
/// into `out`; its schema is the function's result schema even when there are
/// no rows.
#[no_mangle]
pub unsafe extern "C" fn hudi_table_metadata_stream(
    table: *const HudiTable,
    kind: i32,
    out: *mut std::ffi::c_void,
) -> i32 {
    guarded(|| {
        let table = table
            .as_ref()
            .ok_or("hudi_table_metadata_stream: table is null")?;
        if out.is_null() {
            return Err("hudi_table_metadata_stream: out is null".into());
        }
        let batches = match kind {
            0 => kernel::mdt_batches(&table.opened.table)?,
            1 => kernel::commits_batches(&table.opened.table)?,
            2 => kernel::stats_batches(&table.opened.table)?,
            other => return Err(format!("hudi_table_metadata_stream: unknown kind {other}")),
        };
        let schema = batches
            .first()
            .map(|b| b.schema())
            .ok_or("hudi: metadata function produced no schema")?;
        export_stream(out, batches_reader(batches, schema));
        Ok(())
    })
}

/// The `read_hudi` named parameters, each null when absent.
#[repr(C)]
pub struct HudiReadArgs {
    pub as_of: *const c_char,
    pub start: *const c_char,
    pub end: *const c_char,
}

/// One pushed-down predicate: `column op values`, every value rendered as text.
#[repr(C)]
pub struct HudiFilter {
    pub column: *const c_char,
    pub op: *const c_char,
    pub values: *const *const c_char,
    pub n_values: usize,
}

/// What a plan kept after pruning.
#[repr(C)]
pub struct HudiPlanInfo {
    pub slice_count: usize,
    pub partition_count: usize,
    /// Rows in the kept base files, or -1 when a slice does not report a count.
    pub row_estimate: i64,
}

unsafe fn filter_specs(
    filters: *const HudiFilter,
    n: usize,
    what: &str,
) -> Result<Vec<FilterSpec>, String> {
    if n == 0 {
        return Ok(Vec::new());
    }
    if filters.is_null() {
        return Err(format!("{what}: filters is null"));
    }
    std::slice::from_raw_parts(filters, n)
        .iter()
        .map(|f| {
            let column = required_str(f.column, "filter column")?.to_string();
            let op = required_str(f.op, "filter operator")?.to_string();
            if f.n_values > 0 && f.values.is_null() {
                return Err(format!("{what}: filter values is null"));
            }
            let values = optional_slice(f.values, f.n_values)
                .iter()
                .map(|v| required_str(*v, "filter value").map(str::to_string))
                .collect::<Result<Vec<_>, _>>()?;
            Ok(FilterSpec { column, op, values })
        })
        .collect()
}

/// Everything a plan of one table needs, owned, so that it can be made on
/// another thread.
struct PlanRequest {
    opened: Arc<OpenedTable>,
    uri: String,
    schema: SchemaRef,
    query: HudiQueryArgs,
    filters: Vec<FilterSpec>,
}

impl PlanRequest {
    unsafe fn new(
        table: &HudiTable,
        args: &HudiReadArgs,
        filters: *const HudiFilter,
        n_filters: usize,
        what: &str,
    ) -> Result<Self, String> {
        let query = HudiQueryArgs {
            as_of: optional_string(args.as_of, "as_of")?,
            start: optional_string(args.start, "start")?,
            end: optional_string(args.end, "end")?,
            hudi_options: None,
        };
        Ok(Self {
            opened: Arc::clone(&table.opened),
            uri: table.uri.clone(),
            schema: Arc::clone(&table.schema),
            query,
            filters: filter_specs(filters, n_filters, what)?,
        })
    }

    fn plan(self) -> Result<HudiPlan, String> {
        let plan = kernel::plan_scan(&self.opened, &self.query, self.filters)
            .map_err(|e| format!("{e} (table {})", self.uri))?;
        Ok(HudiPlan {
            plan,
            schema: self.schema,
        })
    }
}

/// Plan the read `args` describes, pruning partitions and files with `filters`.
#[no_mangle]
pub unsafe extern "C" fn hudi_plan_create(
    table: *const HudiTable,
    args: *const HudiReadArgs,
    filters: *const HudiFilter,
    n_filters: usize,
    out: *mut *mut HudiPlan,
) -> i32 {
    guarded(|| {
        const WHAT: &str = "hudi_plan_create";
        let table = table.as_ref().ok_or("hudi_plan_create: table is null")?;
        let args = args.as_ref().ok_or("hudi_plan_create: args is null")?;
        if out.is_null() {
            return Err("hudi_plan_create: out is null".into());
        }
        let plan = PlanRequest::new(table, args, filters, n_filters, WHAT)?.plan()?;
        *out = Box::into_raw(Box::new(plan));
        Ok(())
    })
}

/// The most plans made in the background at once, across all tables.
const BACKGROUND_PLAN_LIMIT: usize = 8;
static BACKGROUND_PLANS: Semaphore = Semaphore::const_new(BACKGROUND_PLAN_LIMIT);

/// A plan being made in the background by `hudi_plan_create_start`.
pub struct HudiPendingPlan {
    // Claimed by the task once it has a permit, or by `take` if it comes first.
    request: Arc<Mutex<Option<PlanRequest>>>,
    task: JoinHandle<Result<HudiPlan, String>>,
}

fn claim(request: &Mutex<Option<PlanRequest>>) -> Option<PlanRequest> {
    request
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .take()
}

fn joined(outcome: Result<Result<HudiPlan, String>, JoinError>) -> Result<HudiPlan, String> {
    match outcome {
        Ok(outcome) => outcome,
        Err(e) if e.is_panic() => Err(format!(
            "hudi: internal error: {}",
            panic_message(&e.into_panic())
        )),
        Err(e) => Err(format!("hudi: planning did not finish: {e}")),
    }
}

impl HudiPendingPlan {
    /// Wait for the plan and return it, or the error planning hit. A plan
    /// still waiting for a permit is made here instead, so that a caller does
    /// not wait behind other background plans.
    fn take(mut self) -> Result<HudiPlan, String> {
        if let Some(request) = claim(&self.request) {
            self.task.abort();
            return request.plan();
        }
        joined(kernel::runtime().block_on(&mut self.task))
    }
}

impl Drop for HudiPendingPlan {
    fn drop(&mut self) {
        // Stops a plan still waiting for its turn; one already planning cannot
        // be stopped and drops its result when it finishes.
        self.task.abort();
    }
}

/// Start planning as `hudi_plan_create` would, in the background, and write
/// the handle into `out`. The handle holds what it needs of the table, so the
/// table may be freed first. At most `BACKGROUND_PLAN_LIMIT` plans run at
/// once, and a later one waits for its turn, or is made by
/// `hudi_pending_plan_take` if that comes first. Pass the handle to
/// `hudi_pending_plan_take`, or to `hudi_pending_plan_free` if the plan is not
/// needed.
#[no_mangle]
pub unsafe extern "C" fn hudi_plan_create_start(
    table: *const HudiTable,
    args: *const HudiReadArgs,
    filters: *const HudiFilter,
    n_filters: usize,
    out: *mut *mut HudiPendingPlan,
) -> i32 {
    guarded(|| {
        const WHAT: &str = "hudi_plan_create_start";
        let table = table
            .as_ref()
            .ok_or("hudi_plan_create_start: table is null")?;
        let args = args
            .as_ref()
            .ok_or("hudi_plan_create_start: args is null")?;
        if out.is_null() {
            return Err("hudi_plan_create_start: out is null".into());
        }
        let request = Arc::new(Mutex::new(Some(PlanRequest::new(
            table, args, filters, n_filters, WHAT,
        )?)));
        let claimed = Arc::clone(&request);
        let task = kernel::runtime().spawn(async move {
            let permit = BACKGROUND_PLANS
                .acquire()
                .await
                .map_err(|e| format!("hudi: planning did not start: {e}"))?;
            let request = claim(&claimed).ok_or("hudi: the plan was taken before it started")?;
            // A blocking thread, not a runtime worker: planning blocks on the
            // runtime itself and holds the table's plan lock while it waits.
            // The permit goes with it, so a plan counts until it ends.
            joined(
                tokio::task::spawn_blocking(move || {
                    let _permit = permit;
                    #[cfg(test)]
                    let _running = tests::RunningPlan::enter();
                    request.plan()
                })
                .await,
            )
        });
        *out = Box::into_raw(Box::new(HudiPendingPlan { request, task }));
        Ok(())
    })
}

/// Wait for `pending`, or make its plan here if it has not started, and write
/// the plan into `out`, or fail with the error `hudi_plan_create` would have
/// reported. Consumes `pending` either way.
#[no_mangle]
pub unsafe extern "C" fn hudi_pending_plan_take(
    pending: *mut HudiPendingPlan,
    out: *mut *mut HudiPlan,
) -> i32 {
    guarded(|| {
        if pending.is_null() {
            return Err("hudi_pending_plan_take: pending is null".into());
        }
        let pending = Box::from_raw(pending);
        if out.is_null() {
            return Err("hudi_pending_plan_take: out is null".into());
        }
        *out = Box::into_raw(Box::new(pending.take()?));
        Ok(())
    })
}

/// Free a handle that is not going to be taken.
#[no_mangle]
pub unsafe extern "C" fn hudi_pending_plan_free(pending: *mut HudiPendingPlan) {
    if !pending.is_null() {
        drop(Box::from_raw(pending));
    }
}

#[no_mangle]
pub unsafe extern "C" fn hudi_plan_free(plan: *mut HudiPlan) {
    if !plan.is_null() {
        drop(Box::from_raw(plan));
    }
}

#[no_mangle]
pub unsafe extern "C" fn hudi_plan_info(plan: *const HudiPlan, out: *mut HudiPlanInfo) -> i32 {
    guarded(|| {
        let plan = plan.as_ref().ok_or("hudi_plan_info: plan is null")?;
        let out = out.as_mut().ok_or("hudi_plan_info: out is null")?;
        out.slice_count = plan.plan.slices.len();
        out.partition_count = plan.plan.partition_count();
        out.row_estimate = plan.plan.row_estimate().unwrap_or(-1);
        Ok(())
    })
}

#[derive(Debug)]
struct ReadError(String);

impl std::fmt::Display for ReadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ReadError {}

fn read_error(message: String) -> ArrowError {
    ArrowError::ExternalError(Box::new(ReadError(message)))
}

/// One slice's merged rows as a synchronous batch reader. Every batch is
/// shaped to the projected columns in order; the types are the declared ones,
/// except that a column keeps an encoding the kernel read it with when it
/// carries the same values (a string as a view or dictionary, a decimal in 64
/// bits). The first batch is pulled when the reader is created,
/// so the stream's schema reports those encodings before any batch is handed
/// out, and later batches are cast to the same schema.
struct SliceBatchReader {
    stream: BoxStream<'static, hudi::error::Result<RecordBatch>>,
    schema: SchemaRef,
    pending: Option<Result<RecordBatch, ArrowError>>,
}

impl SliceBatchReader {
    fn new(
        mut stream: BoxStream<'static, hudi::error::Result<RecordBatch>>,
        projected: SchemaRef,
    ) -> Self {
        let first = Self::pull(&mut stream, &projected, true);
        let schema = match &first {
            Some(Ok(batch)) => batch.schema(),
            _ => projected,
        };
        Self {
            stream,
            schema,
            pending: first,
        }
    }

    fn pull(
        stream: &mut BoxStream<'static, hudi::error::Result<RecordBatch>>,
        schema: &SchemaRef,
        keep_encodings: bool,
    ) -> Option<Result<RecordBatch, ArrowError>> {
        // Arrow's stream callbacks carry no panic guard of their own, and a
        // panic unwinding through them would abort the host process.
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            match kernel::runtime().block_on(stream.next()) {
                Some(Ok(batch)) => Some(
                    kernel::align_batch_with(&batch, schema, keep_encodings).map_err(read_error),
                ),
                Some(Err(e)) => Some(Err(read_error(format!("Hudi read failed: {e}")))),
                None => None,
            }
        }));
        match outcome {
            Ok(item) => item,
            Err(payload) => Some(Err(read_error(format!(
                "hudi: internal error: {}",
                panic_message(&payload)
            )))),
        }
    }
}

impl Iterator for SliceBatchReader {
    type Item = Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        if let Some(first) = self.pending.take() {
            return Some(first);
        }
        Self::pull(&mut self.stream, &self.schema, false)
    }
}

impl RecordBatchReader for SliceBatchReader {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

/// Open the stream of slice `slice_index`'s rows, projected to `columns` (in
/// that order) and masked by the plan's filters, in batches of about
/// `batch_size` rows. Writes an `ArrowArrayStream` into `out`.
#[no_mangle]
pub unsafe extern "C" fn hudi_plan_slice_stream(
    plan: *const HudiPlan,
    slice_index: usize,
    columns: *const *const c_char,
    n_columns: usize,
    batch_size: usize,
    out: *mut std::ffi::c_void,
) -> i32 {
    guarded(|| {
        let plan = plan
            .as_ref()
            .ok_or("hudi_plan_slice_stream: plan is null")?;
        if out.is_null() {
            return Err("hudi_plan_slice_stream: out is null".into());
        }
        let slice =
            plan.plan.slices.get(slice_index).ok_or_else(|| {
                format!("hudi_plan_slice_stream: slice {slice_index} out of range")
            })?;
        if n_columns > 0 && columns.is_null() {
            return Err("hudi_plan_slice_stream: columns is null".into());
        }
        let columns = optional_slice(columns, n_columns)
            .iter()
            .map(|c| required_str(*c, "column name").map(str::to_string))
            .collect::<Result<Vec<_>, _>>()?;
        let fields = columns
            .iter()
            .map(|name| {
                plan.schema
                    .field_with_name(name)
                    .cloned()
                    .map_err(|_| format!("read_hudi: no column {name:?} in the table schema"))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let projected = Arc::new(Schema::new(fields));
        let options = kernel::slice_read_options(&plan.plan, &columns, batch_size)?;
        let stream = kernel::open_slice_stream(&plan.plan, slice, &options)?;
        export_stream(out, Box::new(SliceBatchReader::new(stream, projected)));
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::tests::fixture;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    static RUNNING_PLANS: AtomicUsize = AtomicUsize::new(0);
    static PEAK_RUNNING_PLANS: AtomicUsize = AtomicUsize::new(0);

    /// Counts a background plan from when it has a permit until it ends.
    pub(super) struct RunningPlan;

    impl RunningPlan {
        pub(super) fn enter() -> Self {
            let running = RUNNING_PLANS.fetch_add(1, Ordering::SeqCst) + 1;
            PEAK_RUNNING_PLANS.fetch_max(running, Ordering::SeqCst);
            RunningPlan
        }
    }

    impl Drop for RunningPlan {
        fn drop(&mut self) {
            RUNNING_PLANS.fetch_sub(1, Ordering::SeqCst);
        }
    }

    const NO_ARGS: HudiReadArgs = HudiReadArgs {
        as_of: std::ptr::null(),
        start: std::ptr::null(),
        end: std::ptr::null(),
    };

    fn last_error() -> String {
        let message = hudi_last_error();
        if message.is_null() {
            return String::new();
        }
        unsafe { CStr::from_ptr(message) }
            .to_string_lossy()
            .into_owned()
    }

    fn open(name: &str) -> *mut HudiTable {
        let uri = CString::new(fixture(name)).unwrap();
        let mut table = std::ptr::null_mut();
        let rc = unsafe { hudi_table_open(uri.as_ptr(), std::ptr::null(), &mut table) };
        assert_eq!(rc, 0, "{}", last_error());
        table
    }

    fn start(table: *const HudiTable, filters: &[HudiFilter]) -> *mut HudiPendingPlan {
        let mut pending = std::ptr::null_mut();
        let rc = unsafe {
            hudi_plan_create_start(
                table,
                &NO_ARGS,
                filters.as_ptr(),
                filters.len(),
                &mut pending,
            )
        };
        assert_eq!(rc, 0, "{}", last_error());
        pending
    }

    fn info(plan: *const HudiPlan) -> (usize, usize, i64) {
        let mut out = HudiPlanInfo {
            slice_count: 0,
            partition_count: 0,
            row_estimate: 0,
        };
        assert_eq!(
            unsafe { hudi_plan_info(plan, &mut out) },
            0,
            "{}",
            last_error()
        );
        (out.slice_count, out.partition_count, out.row_estimate)
    }

    /// Each planned slice's partition, file id and base file path.
    fn slices(plan: *const HudiPlan) -> Vec<(String, String, Option<String>)> {
        unsafe { &(*plan).plan.slices }
            .iter()
            .map(|slice| {
                (
                    slice.partition_path.clone(),
                    slice.file_id().to_string(),
                    slice.base_file_relative_path().unwrap(),
                )
            })
            .collect()
    }

    fn take(pending: *mut HudiPendingPlan) -> *mut HudiPlan {
        let mut plan = std::ptr::null_mut();
        let rc = unsafe { hudi_pending_plan_take(pending, &mut plan) };
        assert_eq!(rc, 0, "{}", last_error());
        plan
    }

    #[test]
    fn pending_plan_take_matches_create() {
        let table = open("cow_v6_simplekeygen_nonhivestyle");
        let column = CString::new("byteField").unwrap();
        let op = CString::new("IN").unwrap();
        let (ten, thirty) = (CString::new("10").unwrap(), CString::new("30").unwrap());
        let values = [ten.as_ptr(), thirty.as_ptr()];
        let filtered = [HudiFilter {
            column: column.as_ptr(),
            op: op.as_ptr(),
            values: values.as_ptr(),
            n_values: values.len(),
        }];
        let mut planned = Vec::new();
        for filters in [&[][..], &filtered[..]] {
            let mut created = std::ptr::null_mut();
            let rc = unsafe {
                hudi_plan_create(
                    table,
                    &NO_ARGS,
                    filters.as_ptr(),
                    filters.len(),
                    &mut created,
                )
            };
            assert_eq!(rc, 0, "{}", last_error());
            let taken = take(start(table, filters));
            assert!(!slices(taken).is_empty());
            assert_eq!(slices(taken), slices(created));
            assert_eq!(info(taken), info(created));
            planned.push(slices(taken));
            unsafe {
                hudi_plan_free(taken);
                hudi_plan_free(created);
            }
        }
        // The filter pruned, so the comparison covers a pruned plan too.
        assert!(planned[1].len() < planned[0].len());
        unsafe { hudi_table_free(table) };
    }

    #[test]
    fn pending_plans_beyond_the_limit_all_finish() {
        let table = open("cow_v6_nonpartitioned");
        let pending: Vec<_> = (0..3 * BACKGROUND_PLAN_LIMIT)
            .map(|_| start(table, &[]))
            .collect();
        // Freeing some while they may still wait for their turn leaves the
        // others to finish.
        let mut kept = Vec::new();
        for (i, handle) in pending.into_iter().enumerate() {
            if i % 3 == 0 {
                unsafe { hudi_pending_plan_free(handle) };
            } else {
                kept.push(handle);
            }
        }
        let first = take(kept[0]);
        assert!(!slices(first).is_empty());
        for handle in kept.into_iter().skip(1) {
            let plan = take(handle);
            assert_eq!(slices(plan), slices(first));
            unsafe { hudi_plan_free(plan) };
        }
        // The plans of one table run one at a time, so without the limit they
        // would all be running at once, most waiting for the table's plan lock.
        let peak = PEAK_RUNNING_PLANS.load(Ordering::SeqCst);
        assert!(peak <= BACKGROUND_PLAN_LIMIT, "{peak} plans ran at once");
        unsafe {
            hudi_plan_free(first);
            hudi_table_free(table);
        }
    }

    #[test]
    fn pending_plan_taken_before_its_turn_is_made_in_place() {
        let table = open("cow_v6_simplekeygen_nonhivestyle");
        let mut created = std::ptr::null_mut();
        let rc = unsafe { hudi_plan_create(table, &NO_ARGS, std::ptr::null(), 0, &mut created) };
        assert_eq!(rc, 0, "{}", last_error());
        // Every permit is held, as by other plans stuck on a slow store.
        let held = kernel::runtime()
            .block_on(BACKGROUND_PLANS.acquire_many(BACKGROUND_PLAN_LIMIT as u32))
            .unwrap();
        let pending = unsafe { Box::from_raw(start(table, &[])) };
        let (sender, receiver) = std::sync::mpsc::channel();
        let taker = std::thread::spawn(move || sender.send(pending.take()).unwrap());
        let taken = receiver.recv_timeout(Duration::from_secs(10));
        drop(held);
        taker.join().unwrap();
        let plan = taken.expect("take waited for a permit").unwrap();
        assert!(!slices(&plan).is_empty());
        assert_eq!(slices(&plan), slices(created));
        unsafe {
            hudi_plan_free(created);
            hudi_table_free(table);
        }
    }

    #[test]
    fn pending_plan_outlives_its_table() {
        let table = open("cow_v6_nonpartitioned");
        let pending = start(table, &[]);
        unsafe { hudi_table_free(table) };
        let mut plan = std::ptr::null_mut();
        let rc = unsafe { hudi_pending_plan_take(pending, &mut plan) };
        assert_eq!(rc, 0, "{}", last_error());
        assert!(info(plan).0 > 0);
        unsafe { hudi_plan_free(plan) };
    }

    #[test]
    fn pending_plan_free_without_take_releases_the_table() {
        let table = open("cow_v6_nonpartitioned");
        let opened = Arc::downgrade(unsafe { &(*table).opened });
        let pending = start(table, &[]);
        unsafe {
            hudi_pending_plan_free(pending);
            hudi_table_free(table);
        }
        // The plan finishes or never starts; either way nothing holds the
        // table once it is done.
        let deadline = Instant::now() + Duration::from_secs(30);
        while opened.upgrade().is_some() {
            assert!(
                Instant::now() < deadline,
                "the background plan kept the table"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    #[test]
    fn pending_plan_reports_the_error_create_reports() {
        let table = open("cow_v6_nonpartitioned");
        let column = CString::new("intField").unwrap();
        let op = CString::new("LIKE").unwrap();
        let value = CString::new("1").unwrap();
        let values = [value.as_ptr()];
        let filters = [HudiFilter {
            column: column.as_ptr(),
            op: op.as_ptr(),
            values: values.as_ptr(),
            n_values: 1,
        }];
        let mut plan = std::ptr::null_mut();
        let rc = unsafe { hudi_plan_create(table, &NO_ARGS, filters.as_ptr(), 1, &mut plan) };
        assert_ne!(rc, 0);
        let expected = last_error();
        assert!(
            expected.contains("unsupported filter operator"),
            "{expected}"
        );

        // Planning fails in the background, so starting succeeds.
        let pending = start(table, &filters);
        let rc = unsafe { hudi_pending_plan_take(pending, &mut plan) };
        assert_ne!(rc, 0);
        assert!(plan.is_null());
        assert_eq!(last_error(), expected);

        let mut pending = std::ptr::null_mut();
        let rc = unsafe {
            hudi_plan_create_start(
                std::ptr::null(),
                &NO_ARGS,
                std::ptr::null(),
                0,
                &mut pending,
            )
        };
        assert_ne!(rc, 0);
        assert_eq!(last_error(), "hudi_plan_create_start: table is null");
        unsafe { hudi_table_free(table) };
    }
}
