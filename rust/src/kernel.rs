//! The Hudi side of the extension: opening a table, planning a read (file
//! slices after partition and file pruning), streaming one slice's merged rows,
//! and the metadata table functions. Everything here is plain Rust over the
//! hudi-rs kernel; `ffi` exposes it over a C ABI.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::OnceLock;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use futures::stream::BoxStream;
use hudi::config::table::HudiTableConfig;
use hudi::config::HudiConfigs;
use hudi::expr::filter::Filter;
use hudi::file_group::file_slice::FileSlice;
use hudi::file_group::reader::FileGroupReader;
use hudi::metadata::HUDI_METADATA_DIR;
use hudi::object_store::path::Path as ObjectPath;
use hudi::object_store::{self, ObjectStore, ObjectStoreScheme};
use hudi::storage::util::join_url_segments;
use hudi::storage::Storage;
use hudi::table::builder::TableBuilder;
use hudi::table::{QueryType, ReadOptions, Table};
use hudi::timeline::instant::{Instant, State};
use hudi::timeline::DEFAULT_LOADING_ACTIONS;
#[allow(deprecated)]
use parquet::arrow::async_reader::{AsyncFileReader, ParquetObjectReader};
use parquet::basic::{ConvertedType, LogicalType, Type as PhysicalType};
use parquet::file::metadata::ParquetMetaData;
use parquet::file::statistics::Statistics;
use url::Url;

use crate::duckdb_io::{is_engine_access_denied, store_root, DuckDbObjectStore, FileIo};

/// Shared multi-thread tokio runtime driving the async hudi-rs kernel.
static RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();

pub fn runtime() -> &'static tokio::runtime::Runtime {
    RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .expect("failed to build tokio runtime")
    })
}

/// Blocking pool dedicated to the engine's leaf reads. The open and planning
/// wrappers block kernel blocking-pool threads awaiting these reads, so both
/// kinds of work once shared one bounded pool and could starve each other
/// (the C1-6 ring). A read never awaits back into the kernel runtime — it is
/// a synchronous C++ call — so this pool breaks that ring: its threads only
/// ever run reads.
static ENGINE_IO: OnceLock<tokio::runtime::Runtime> = OnceLock::new();

pub fn engine_io() -> &'static tokio::runtime::Runtime {
    ENGINE_IO.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .max_blocking_threads(64)
            .enable_all()
            .build()
            .expect("failed to build engine I/O runtime")
    })
}

/// Parsed `read_hudi` arguments (positional + named), used to build the kernel's
/// `ReadOptions` and to open the table with any cloud/storage credentials.
#[derive(Clone, Debug, Default)]
pub struct HudiQueryArgs {
    /// `as_of =>` commit timestamp: time-travel to the latest commit <= this instant.
    pub as_of: Option<String>,
    /// `start =>` + `end =>` (both given): incremental read of commits in
    /// (`start`, `end`]. At least one of them implies `QueryType::Incremental`.
    pub start: Option<String>,
    /// Incremental upper bound (inclusive).
    pub end: Option<String>,
    /// `hudi_option =>` the raw `k=v; k2=v2` string. Parsed into `(key, value)`
    /// pairs by [`parse_hudi_option`] (cloud credentials `hoodie.s3…` /
    /// `hoodie.gcs…` / `hoodie.aws.region`, read tuning like
    /// `hoodie.file_group_reader.version`). Forwarded to both the table open and
    /// the read.
    pub hudi_options: Option<String>,
}

/// One pushed-down predicate, as the extension hands it to the kernel: a column
/// name, an operator token (`=`, `!=`, `<`, `<=`, `>`, `>=`, `IN`, `NOT IN`) and
/// its literal values rendered as strings, which the kernel casts to the
/// column's Arrow type.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FilterSpec {
    pub column: String,
    pub op: String,
    pub values: Vec<String>,
}

impl FilterSpec {
    fn to_kernel(&self) -> Result<Filter, String> {
        let op = self
            .op
            .parse::<hudi::expr::ExprOperator>()
            .map_err(|e| format!("hudi_scan: unsupported filter operator {:?}: {e}", self.op))?;
        Filter::new(self.column.clone(), op, self.values.clone())
            .map_err(|e| format!("hudi_scan: invalid filter on {:?}: {e}", self.column))
    }
}

/// Build the hudi-rs [`ReadOptions`] from the parsed query arguments, as
/// `read_hudi` plans its scan with them, so the mapping `as_of`/`start`/`end` →
/// `QueryType` + timestamps is testable in isolation. Returns an error if a
/// `hudi_option` entry is malformed.
pub fn read_options_for(args: &HudiQueryArgs) -> Result<ReadOptions, String> {
    let mut options = ReadOptions::new();
    for (k, v) in parse_hudi_option(args)? {
        options = options.with_hudi_option(k, v);
    }
    match (&args.start, &args.end) {
        (Some(start), Some(end)) => {
            options = options
                .with_query_type(QueryType::Incremental)
                .with_start_timestamp(start)
                .with_end_timestamp(end);
        }
        (Some(start), None) => {
            options = options
                .with_query_type(QueryType::Incremental)
                .with_start_timestamp(start);
        }
        (None, Some(end)) => {
            options = options
                .with_query_type(QueryType::Incremental)
                .with_end_timestamp(end);
        }
        (None, None) => {
            if let Some(as_of) = &args.as_of {
                options = options
                    .with_query_type(QueryType::Snapshot)
                    .with_as_of_timestamp(as_of);
            }
        }
    }
    Ok(options)
}

/// Parse a `hudi_option` `k=v; k2=v2` string into `(key, value)` pairs.
/// Returns an error naming the first malformed entry (one without `=`).
pub fn parse_hudi_option(args: &HudiQueryArgs) -> Result<Vec<(String, String)>, String> {
    match &args.hudi_options {
        Some(raw) => raw
            .split(';')
            .map(|kv| kv.trim())
            .filter(|kv| !kv.is_empty())
            .map(|kv| {
                let (k, v) = kv
                    .split_once('=')
                    .ok_or_else(|| format!("hudi_option entry {kv:?} has no '=' separator"))?;
                Ok((k.trim().to_string(), v.trim().to_string()))
            })
            .collect(),
        None => Ok(Vec::new()),
    }
}

/// An opened table together with the `hudi_option` pairs it was opened with,
/// which every read of it is also configured with.
pub struct OpenedTable {
    pub table: Table,
    pub hudi_options: Option<String>,
    /// Whether the table reads its files through the engine's file I/O.
    pub engine_io: bool,
    /// The store the table was opened with, or `None` when hudi-rs built its
    /// own.
    store: Option<Arc<dyn ObjectStore>>,
    /// The store reading through the engine's file I/O, when the table does.
    engine_store: Option<Arc<DuckDbObjectStore>>,
    /// The store a plan reads a base file's footer through: the one the table
    /// was opened with, else the one hudi-rs built from the table's options.
    footer_store: Option<Arc<dyn ObjectStore>>,
    // The kernel's file-system view keeps the file groups each plan listed and
    // pruned, so plans of one table must not interleave.
    plan_lock: Mutex<()>,
    // Only admitted scans can construct a reader with unrestricted storage.
    data_builder: Option<TableBuilder>,
}

/// Open the table at `uri` with the `hudi_option` pairs (cloud credentials, read
/// tuning) applied. With `io`, the table reads its files through it, while
/// listing and writes keep a store built from `uri` and the storage options.
/// When `io` is not authorized to read the table (the engine's credentials do
/// not reach it, say), the table is opened again with hudi-rs's own I/O, and if
/// that fails too the error names both failures.
pub fn open_table(
    uri: &str,
    hudi_options: Option<String>,
    io: Option<FileIo>,
) -> Result<OpenedTable, String> {
    // The private prefix also separates metadata-only handles in the C++ cache.
    let (budgeted, hudi_options) = match hudi_options
        .as_deref()
        .and_then(|s| s.strip_prefix("hoodie.duckdb.metadata.only=true;"))
    {
        Some(rest) => (true, (!rest.is_empty()).then(|| rest.to_owned())),
        None => (false, hudi_options),
    };
    let args = HudiQueryArgs {
        hudi_options,
        ..Default::default()
    };
    let open_opts = parse_hudi_option(&args)?;
    let metadata = if budgeted {
        Some(store_path(&table_url(uri)?, ".hoodie")?)
    } else {
        None
    };
    // hudi-rs builds its own store for a local table, and refuses a Windows
    // path with backslashes; a file:// URI for the same directory opens.
    let base_uri = hudi_table_uri(uri);
    let open = |store: Option<Arc<dyn ObjectStore>>| {
        let mut builder =
            TableBuilder::from_base_uri(base_uri.as_ref()).with_options(open_opts.clone());
        if let Some(store) = store {
            let store: Arc<dyn ObjectStore> = match &metadata {
                Some(path) => Arc::new(crate::budget::MetadataOnly {
                    inner: store,
                    metadata: path.clone(),
                }),
                None => store,
            };
            builder = builder.with_object_store(store);
        }
        runtime().block_on(builder.build())
    };
    let engine_store = io
        .map(|io| engine_object_store(uri, &open_opts, io))
        .transpose()?;
    let engine_io = engine_store.is_some();
    // A URI or options no store can be built from are left to hudi-rs, which
    // reports the same error.
    let own_store = || -> Result<Option<Arc<dyn ObjectStore>>, String> {
        if !budgeted {
            return Ok(remote_object_store(uri, &open_opts).ok().flatten());
        }
        let url = table_url(uri)?;
        let options = fallback_storage_options(&open_opts, std::env::vars());
        build_object_store(&url, options)
            .map(Some)
            .map_err(|e| e.to_string())
    };
    let store = match &engine_store {
        Some(store) => Some(store.clone() as Arc<dyn ObjectStore>),
        None => own_store()?,
    };
    let failed = |e| format!("failed to open Hudi table at {uri}: {e}");
    let (table, engine_store, store) = match open(store.clone()) {
        Err(e) if engine_io && is_engine_access_denied(&e) => {
            let own = own_store()?;
            match open(own.clone()) {
                Ok(table) => (table, None, own),
                Err(fallback) => {
                    return Err(format!(
                        "{}; opening it again with hudi-rs's own I/O also failed: {fallback}",
                        failed(e)
                    ))
                }
            }
        }
        opened => (opened.map_err(failed)?, engine_store, store),
    };
    let footer_store = store
        .clone()
        .or_else(|| own_object_store(&table, &open_opts));
    let data_builder = if budgeted {
        Some(
            TableBuilder::from_base_uri(uri)
                .with_options(open_opts)
                .with_object_store(store.clone().ok_or("missing budgeted scan storage")?),
        )
    } else {
        None
    };
    Ok(OpenedTable {
        data_builder,
        table,
        hudi_options: args.hudi_options,
        engine_io: engine_store.is_some(),
        engine_store,
        store,
        footer_store,
        plan_lock: Mutex::new(()),
    })
}

/// A store that reads through `io` and lists and writes through the store
/// hudi-rs would build for `uri` from the same options. An s3 or s3a table
/// is listed with the secret `io` reads it with, when `io` carries one.
fn engine_object_store(
    uri: &str,
    open_opts: &[(String, String)],
    io: FileIo,
) -> Result<Arc<DuckDbObjectStore>, String> {
    let url = table_url(uri)?;
    let root = store_root(&url)?;
    let mut options = fallback_storage_options(open_opts, std::env::vars());
    if let Some(bucket) = s3_bucket(&url).filter(|_| !io.secret().is_empty()) {
        apply_s3_secret(&mut options, bucket, io.secret());
        if !REGION_OPTIONS.iter().any(|key| options.contains_key(*key)) {
            if let Some(region) = bucket_region(bucket) {
                options.insert("aws_region".to_string(), region);
            }
        }
    }
    let fallback = shared_object_store(&url, root.clone(), options)?;
    Ok(Arc::new(DuckDbObjectStore::new(root, io, fallback)))
}

/// The bucket of an `s3://` or `s3a://` table.
fn s3_bucket(url: &Url) -> Option<&str> {
    matches!(url.scheme(), "s3" | "s3a")
        .then(|| url.host_str())
        .flatten()
}

/// Storage options, as the environment names them, that sign S3 requests or
/// choose the host they go to: a secret's listing takes these from the secret
/// alone.
const S3_SECRET_OPTIONS: [&str; 7] = [
    "aws_access_key_id",
    "aws_secret_access_key",
    "aws_session_token",
    "aws_token",
    "aws_endpoint",
    "aws_endpoint_url",
    "aws_endpoint_url_s3",
];

/// Storage options that settle which region or host an S3 store addresses.
const REGION_OPTIONS: [&str; 3] = ["aws_region", "aws_default_region", "aws_endpoint"];

/// Makes `options` reach `bucket` the way the engine does with the S3 secret
/// `secret` (fields `key_id`, `secret`, `session_token`, `region`,
/// `endpoint`, `url_style`, `use_ssl`): it signs with the secret's keys, or
/// not at all when the secret lacks either, and takes its region and endpoint.
/// The environment's credentials and endpoints are dropped, so the secret's
/// keys never go to a host it does not name.
fn apply_s3_secret(
    options: &mut HashMap<String, String>,
    bucket: &str,
    secret: &[(String, String)],
) {
    let field = |name: &str| {
        secret
            .iter()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.trim())
            .filter(|value| !value.is_empty())
    };
    let mut from_secret: Vec<(&str, String)> = Vec::new();
    match (field("key_id"), field("secret")) {
        (Some(key_id), Some(secret_key)) => {
            from_secret.push(("aws_access_key_id", key_id.into()));
            from_secret.push(("aws_secret_access_key", secret_key.into()));
            from_secret.extend(field("session_token").map(|v| ("aws_session_token", v.into())));
        }
        _ => from_secret.push(("aws_skip_signature", "true".into())),
    }
    from_secret.extend(field("region").map(|v| ("aws_region", v.into())));
    if let Some(endpoint) = field("endpoint").filter(|endpoint| !is_aws_endpoint(endpoint)) {
        let use_ssl = field("use_ssl").is_none_or(|v| !v.eq_ignore_ascii_case("false"));
        let (scheme, host) = endpoint
            .split_once("://")
            .unwrap_or((if use_ssl { "https" } else { "http" }, endpoint));
        let host = host.trim_end_matches('/');
        // object_store sends a virtual-hosted request to the endpoint as given,
        // so it has to name the bucket's own host.
        let virtual_hosted =
            field("url_style").is_some_and(|style| style.eq_ignore_ascii_case("vhost"));
        let endpoint = if virtual_hosted {
            format!("{scheme}://{bucket}.{host}")
        } else {
            format!("{scheme}://{host}")
        };
        from_secret.push(("aws_endpoint", endpoint));
        from_secret.push((
            "aws_virtual_hosted_style_request",
            virtual_hosted.to_string(),
        ));
        if scheme.eq_ignore_ascii_case("http") {
            from_secret.push(("aws_allow_http", "true".into()));
        }
    }
    options.retain(|key, _| !S3_SECRET_OPTIONS.contains(&key.as_str()));
    options.extend(from_secret.into_iter().map(|(k, v)| (k.to_string(), v)));
}

/// Whether `endpoint` is an AWS S3 endpoint, which object_store derives from
/// the region on its own.
fn is_aws_endpoint(endpoint: &str) -> bool {
    let host = endpoint
        .split_once("://")
        .map_or(endpoint, |(_, rest)| rest);
    let host = host.split(['/', ':']).next().unwrap_or_default();
    host.starts_with("s3.") && host.ends_with(".amazonaws.com")
}

/// What asking S3 for a bucket's region found, `None` where it failed, so a
/// bucket is asked once per process.
static BUCKET_REGIONS: OnceLock<Mutex<HashMap<String, Option<String>>>> = OnceLock::new();

/// The region of the S3 bucket `bucket`, from a `HeadBucket` request, which
/// answers with the region even when it denies access; `None` when the
/// request fails.
fn bucket_region(bucket: &str) -> Option<String> {
    let regions = BUCKET_REGIONS.get_or_init(|| Mutex::new(HashMap::new()));
    if let Some(region) = regions
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .get(bucket)
    {
        return region.clone();
    }
    let client = object_store::ClientOptions::new()
        .with_connect_timeout(Duration::from_secs(5))
        .with_timeout(Duration::from_secs(10));
    let region = runtime()
        .block_on(object_store::aws::resolve_bucket_region(bucket, &client))
        .ok();
    let mut regions = regions.lock().unwrap_or_else(PoisonError::into_inner);
    if regions.len() >= MAX_SHARED_STORES {
        regions.clear();
    }
    regions.insert(bucket.to_string(), region.clone());
    region
}

/// The URI hudi-rs is handed for a table.
///
/// A Windows path such as `C:\tmp\t` is not a URL and object_store refuses to
/// build a store for it; the same path as `file:///C:/tmp/t` is. Paths that
/// already carry a scheme, and every path on other platforms, pass through.
fn hudi_table_uri(uri: &str) -> std::borrow::Cow<'_, str> {
    #[cfg(windows)]
    {
        let looks_local = !uri.contains("://") && uri.as_bytes().get(1) == Some(&b':');
        if looks_local {
            if let Ok(url) = Url::from_file_path(uri) {
                return std::borrow::Cow::Owned(url.to_string());
            }
        }
    }
    std::borrow::Cow::Borrowed(uri)
}

fn table_url(uri: &str) -> Result<Url, String> {
    Url::parse(uri)
        .or_else(|_| Url::from_directory_path(uri).map_err(|_| "not an absolute path"))
        .map_err(|e| format!("hudi: invalid table URI {uri}: {e}"))
}

/// The store hudi-rs would build for a table at `uri`, through
/// [`shared_object_store`], or `None` for a local table, which hudi-rs opens
/// its own store for.
fn remote_object_store(
    uri: &str,
    open_opts: &[(String, String)],
) -> Result<Option<Arc<dyn ObjectStore>>, String> {
    let url = table_url(uri)?;
    if url.scheme() == "file" {
        return Ok(None);
    }
    let root = store_root(&url)?;
    let options = fallback_storage_options(open_opts, std::env::vars());
    shared_object_store(&url, root, options).map(Some)
}

// hudi-rs locks individual timeline operations, but eager rollback also
// requires exclusive access across open and append. Prevent overlapping COPY
// writes through this library; deployments still need one writer per table.
pub(crate) struct CopyWriteLease(String);

static ACTIVE_COPY_WRITES: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();

impl CopyWriteLease {
    pub(crate) fn acquire(table: String) -> Result<Self, String> {
        let mut active = ACTIVE_COPY_WRITES
            .get_or_init(Mutex::default)
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if !active.insert(table.clone()) {
            return Err("another Hudi COPY is writing this table".to_string());
        }
        Ok(Self(table))
    }
}

impl Drop for CopyWriteLease {
    fn drop(&mut self) {
        ACTIVE_COPY_WRITES
            .get_or_init(Mutex::default)
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&self.0);
    }
}

pub(crate) struct S3WriteTarget {
    pub(crate) uri: Url,
    pub(crate) store: Arc<dyn ObjectStore>,
    pub(crate) prefix: ObjectPath,
    pub(crate) identity: String,
}

impl S3WriteTarget {
    pub(crate) fn bind(target: &str, secret: &[(String, String)]) -> Result<Self, String> {
        let uri = Url::parse(target).map_err(|_| "invalid s3:// table URI")?;
        let bucket = s3_bucket(&uri).ok_or("s3:// table URI requires a bucket")?;
        if !uri.username().is_empty()
            || uri.password().is_some()
            || uri.query().is_some()
            || uri.fragment().is_some()
            || uri.port().is_some()
        {
            return Err("s3:// table URI must contain only a bucket and table path".to_string());
        }

        // The write client uses only the matched DuckDB secret. Never fall
        // back to env credentials, even when a secret is missing or unsigned.
        let mut options = HashMap::new();
        apply_s3_secret(&mut options, bucket, secret);
        if options.contains_key("aws_skip_signature") {
            return Err(
                "Hudi COPY to S3 requires a matching DuckDB S3 secret with credentials".to_string(),
            );
        }
        let (store, path) = object_store::parse_url_opts(&uri, options)
            .map_err(|_| "could not configure S3 for Hudi COPY from the DuckDB secret")?;
        let identity = format!("s3://{bucket}/{path}");
        let identity = identity.trim_end_matches('/');
        // The secret was selected for the literal target. Do not let URL
        // normalization move the write to a different object prefix.
        if target.strip_suffix('/').unwrap_or(target) != identity {
            return Err("Hudi COPY requires a canonical s3:// table URI".to_string());
        }
        Ok(Self {
            uri,
            store: Arc::from(store),
            prefix: path,
            identity: identity.to_string(),
        })
    }

    pub(crate) fn builder(&self) -> TableBuilder {
        TableBuilder::from_base_uri(self.uri.as_str()).with_object_store(self.store.clone())
    }
}

fn bind_write_target(
    target: &str,
    secret: &[(String, String)],
) -> Result<(TableBuilder, CopyWriteLease), String> {
    if target.starts_with("s3://") {
        let target = S3WriteTarget::bind(target, secret)?;
        let lease = CopyWriteLease::acquire(target.identity.clone())?;
        runtime().block_on(crate::s3_ddl::check_writable(&target))?;
        Ok((target.builder(), lease))
    } else {
        let path = std::fs::canonicalize(target).map_err(|e| e.to_string())?;
        let uri = Url::from_directory_path(path)
            .map_err(|_| "Hudi COPY requires an absolute local table path")?;
        if uri.host().is_some() {
            return Err("Hudi COPY requires a local table path".to_string());
        }
        let lease = CopyWriteLease::acquire(uri.to_string())?;
        Ok((TableBuilder::from_base_uri(uri.as_str()), lease))
    }
}

#[path = "alter.rs"]
pub mod alter;
#[path = "mixed_merge.rs"]
mod mixed_merge;

pub fn compact_table(target: &str, secret: &[(String, String)]) -> Result<u64, String> {
    let (mut builder, _lease) = bind_write_target(target, secret)?;
    runtime().block_on(async {
        let mut table = builder.build().await.map_err(|e| e.to_string())?;
        let result = table.compact().await.map_err(|e| e.to_string())?;
        Ok(result.num_file_groups as u64)
    })
}

fn partition_fields(table: &Table) -> Vec<String> {
    table
        .hudi_configs
        .get_or_default(HudiTableConfig::PartitionFields)
        .into()
}

// hudi-core 0.7 encodes the field name for all v9 COMPLEX keys. Its legacy
// encoding flag only affects older COMPLEX/SPARK_SQL tables; SIMPLE stays bare.
fn uses_v9_complex_keys(table: &Table) -> bool {
    let configs = &table.hudi_configs;
    configs.get_raw(HudiTableConfig::TableVersion) == Some("9")
        && configs.get_raw(HudiTableConfig::KeyGeneratorType) == Some("COMPLEX")
}

fn mutation_record_key(field: &str, value: &str, complex: bool) -> String {
    if complex {
        format!("{field}:{value}")
    } else {
        value.to_owned()
    }
}

// Build the path from the configured field order. Restrict values to the
// same safe subset used for single-field mutations, independent of URL encoding.
fn mutation_partition_path(
    batch: &RecordBatch,
    row: usize,
    fields: &[String],
    hive: bool,
) -> Result<String, String> {
    use arrow::array::Array;
    let mut parts = Vec::with_capacity(fields.len());
    for field in fields {
        let col = batch
            .column_by_name(field)
            .ok_or("missing Hudi partition field")?;
        if col.is_null(row) {
            return Err("NULL Hudi partition field".into());
        }
        let value = arrow::util::display::array_value_to_string(col.as_ref(), row)
            .map_err(|e| e.to_string())?;
        if value.is_empty()
            || value.starts_with('.')
            || !value
                .chars()
                .all(|c| c.is_alphanumeric() || "_- .".contains(c))
        {
            return Err(format!(
                "unsupported Hudi partition path component for field '{field}'"
            ));
        }
        parts.push(if hive {
            format!("{field}={value}")
        } else {
            value
        });
    }
    Ok(parts.join("/"))
}

// The attached rowid is the stored record key. An index can return just one
// copy even when several partitions contain that key. Check the live rows
// independently, retaining only requested keys, before starting a write.
async fn write_partitioned(
    table: &mut Table,
    mut batch: RecordBatch,
    operation: i32,
) -> Result<(), String> {
    use arrow::array::{Array, ArrayRef, AsArray};
    use futures::StreamExt;
    use hudi::index::{HoodieIndex, HoodieKey};
    let (field, _) = write_layout(table)?;
    let fields = partition_fields(table);
    let complex = uses_v9_complex_keys(table);
    let hive: bool = table
        .hudi_configs
        .get_or_default(HudiTableConfig::IsHiveStylePartitioning)
        .into();
    let text = |array: &ArrayRef| {
        arrow_cast::cast(array.as_ref(), &DataType::Utf8).map_err(|e| e.to_string())
    };
    let marker = if operation == 4 {
        let last = batch
            .num_columns()
            .checked_sub(1)
            .ok_or("missing Hudi MERGE marker")?;
        Some(text(&batch.remove_column(last))?)
    } else {
        None
    };
    let delete = operation == 2;
    let column = if delete {
        if batch.num_columns() != 1 {
            return Err("Hudi DELETE requires one record key column".into());
        }
        batch.column(0)
    } else {
        batch
            .column_by_name(&field)
            .ok_or("missing Hudi record key")?
    };
    if !delete
        && !matches!(
            column.data_type(),
            DataType::Utf8 | DataType::Int32 | DataType::Int64
        )
    {
        return Err("partitioned Hudi writes require a VARCHAR, INTEGER or BIGINT key".into());
    }
    let keys = text(column)?;
    let keys = keys
        .as_string::<i32>()
        .iter()
        .map(|key| {
            let key = key
                .filter(|value| !value.is_empty())
                .ok_or("empty or NULL Hudi record key")?;
            Ok(if delete {
                // DELETE and delete-only MERGE already project the stored rowid.
                key.to_owned()
            } else {
                mutation_record_key(&field, key, complex)
            })
        })
        .collect::<Result<Vec<_>, String>>()?;
    let mut requested = HashSet::new();
    for key in &keys {
        if !requested.insert(key.as_str()) {
            return Err("Hudi partition mutations require distinct record keys".into());
        }
    }
    let options =
        ReadOptions::default().with_projection(["_hoodie_record_key", "_hoodie_partition_path"]);
    let mut stream = table
        .read_stream(&options)
        .await
        .map_err(|e| e.to_string())?;
    let mut stored = HashMap::new();
    while let Some(rows) = stream.next().await {
        let rows = rows.map_err(|e| e.to_string())?;
        let ids = text(
            rows.column_by_name("_hoodie_record_key")
                .ok_or("missing stored Hudi key")?,
        )?;
        let paths = text(
            rows.column_by_name("_hoodie_partition_path")
                .ok_or("missing Hudi partition path")?,
        )?;
        for (id, path) in ids
            .as_string::<i32>()
            .iter()
            .zip(paths.as_string::<i32>().iter())
        {
            let id = id.ok_or("NULL stored Hudi key")?;
            if requested.contains(id) {
                let path = path
                    .filter(|s| !s.is_empty())
                    .ok_or("empty stored Hudi partition path")?;
                if stored.insert(id.to_owned(), path.to_owned()).is_some() {
                    return Err("ambiguous Hudi record key across stored rows".into());
                }
            }
        }
    }
    let mut targets = Vec::with_capacity(batch.num_rows());
    for (i, id) in keys.iter().enumerate() {
        let old = stored.get(id);
        if let Some(marker) = &marker {
            let matched = marker.as_string::<i32>();
            if matched.is_valid(i) != old.is_some()
                || (matched.is_valid(i) && matched.value(i) != id.as_str())
            {
                return Err("Hudi MERGE action conflicts with record key existence".into());
            }
        } else if old.is_none() {
            return Err("missing Hudi mutation target".into());
        }
        let path = if delete {
            old.ok_or("missing Hudi DELETE target")?.clone()
        } else {
            let path = mutation_partition_path(&batch, i, &fields, hive)?;
            if old.is_some_and(|s| s != &path) {
                return Err("Hudi cannot change partition path".into());
            }
            path
        };
        targets.push(HoodieKey {
            record_key: id.to_owned(),
            partition_path: path,
        });
    }
    let locations = hudi::index::for_table_checked(table)
        .await
        .tag_location(table, &targets)
        .await
        .map_err(|e| e.to_string())?;
    for target in &targets {
        let location = locations.get(target).ok_or("missing Hudi index result")?;
        if location.as_ref().map(|l| &l.partition_path) != stored.get(&target.record_key) {
            return Err("Hudi index disagrees with stored partition".into());
        }
    }
    if delete {
        table.delete_keys(targets).await
    } else {
        table.upsert([batch]).await
    }
    .map_err(|e| e.to_string())?;
    Ok(())
}

pub fn write_table(
    target: &str,
    secret: &[(String, String)],
    batch: RecordBatch,
    operation: i32,
    expected_snapshot: Option<String>,
    cow_only: bool,
) -> Result<(), String> {
    let (mut builder, _lease) = bind_write_target(target, secret)?;
    runtime().block_on(async {
        let mut table = builder.build().await.map_err(|e| e.to_string())?;
        if cow_only && table.is_mor() {
            return Err(
                "Hive Metastore read-optimized Hudi aliases are read-only; use the realtime table"
                    .into(),
            );
        }
        if operation == 5 && expected_snapshot.is_none() {
            return Err("mixed Hudi MERGE requires a known snapshot".into());
        }
        if let Some(snapshot) = expected_snapshot {
            if snapshot == "unknown" || table_snapshot_id(&table) != snapshot {
                return Err(
                    "Hudi table snapshot changed before the write; retry the statement".into(),
                );
            }
        }
        // A mixed plan may select only deletes or only upserts at runtime.
        // Keep those on the existing key-based paths, including empty targets.
        let (operation, batch) = if operation == 5 {
            use arrow::array::{Array, AsArray};
            let mut batch = batch;
            if batch.num_columns() < 3 {
                return Err("missing mixed Hudi MERGE columns".into());
            }
            let flags = batch.remove_column(batch.num_columns() - 1);
            let mask = flags.as_boolean_opt().ok_or("invalid Hudi delete mask")?;
            if mask.null_count() != 0 {
                return Err("NULL Hudi delete flag".into());
            }
            match mask.true_count() {
                0 => (4, batch),
                n if n == batch.num_rows() => {
                    let keys = batch
                        .project(&[batch.num_columns() - 1])
                        .map_err(|e| e.to_string())?;
                    (2, keys)
                }
                _ => return mixed_merge::apply(&mut table, &mut builder, batch, mask).await,
            }
        } else {
            (operation, batch)
        };
        if matches!(operation, 1 | 2 | 4) && !partition_fields(&table).is_empty() {
            return write_partitioned(&mut table, batch, operation).await;
        }
        match operation {
            0 => table.append([batch]).await,
            1 => {
                use arrow::array::AsArray;
                let (key, _) = write_layout(&table)?;
                let keys = batch
                    .column_by_name(&key)
                    .ok_or("missing Hudi record key")?;
                let keys =
                    arrow_cast::cast(keys.as_ref(), &DataType::Utf8).map_err(|e| e.to_string())?;
                let unique: HashSet<_> = keys.as_string::<i32>().iter().flatten().collect();
                if unique.len() != batch.num_rows() {
                    return Err("Hudi UPDATE requires distinct non-NULL record keys".into());
                }
                table.upsert([batch]).await
            }
            2 => {
                use arrow::array::AsArray;
                write_layout(&table)?;
                if batch.num_columns() != 1 {
                    return Err("Hudi DELETE requires one record key column".into());
                }
                let column = arrow_cast::cast(batch.column(0).as_ref(), &DataType::Utf8)
                    .map_err(|e| e.to_string())?;
                let keys: BTreeSet<_> = column.as_string::<i32>().iter().flatten().collect();
                if keys.len() != batch.num_rows() {
                    return Err("Hudi DELETE requires distinct non-NULL record keys".into());
                }
                table
                    .delete_keys(keys.into_iter().map(|key| hudi::index::HoodieKey {
                        record_key: key.to_owned(),
                        partition_path: String::new(),
                    }))
                    .await
            }
            4 => {
                use arrow::array::AsArray;
                use hudi::index::{HoodieIndex, HoodieKey};
                let (key_field, _) = write_layout(&table)?;
                let marker = batch
                    .num_columns()
                    .checked_sub(1)
                    .ok_or("missing Hudi MERGE key marker")?;
                let matched = arrow_cast::cast(batch.column(marker).as_ref(), &DataType::Utf8)
                    .map_err(|e| e.to_string())?;
                let mut batch = batch;
                batch.remove_column(marker);
                let column = batch
                    .column_by_name(&key_field)
                    .ok_or("missing Hudi record key")?;
                let column = arrow_cast::cast(column.as_ref(), &DataType::Utf8)
                    .map_err(|e| e.to_string())?;
                let mut seen = HashSet::new();
                let mut keys = Vec::with_capacity(batch.num_rows());
                let mut expected = Vec::with_capacity(batch.num_rows());
                for (key, matched) in column
                    .as_string::<i32>()
                    .iter()
                    .zip(matched.as_string::<i32>().iter())
                {
                    let key = key.ok_or("Hudi MERGE requires non-NULL record keys")?;
                    if !seen.insert(key) {
                        return Err("Hudi MERGE requires distinct record keys".into());
                    }
                    if matched.is_some_and(|old_key| old_key != key) {
                        return Err("Hudi MERGE cannot change a matched record key".into());
                    }
                    keys.push(HoodieKey {
                        record_key: key.to_owned(),
                        partition_path: String::new(),
                    });
                    expected.push(matched.is_some());
                }
                let locations = hudi::index::for_table_checked(&table)
                    .await
                    .tag_location(&table, &keys)
                    .await
                    .map_err(|e| e.to_string())?;
                for (key, existed) in keys.iter().zip(expected) {
                    if locations.get(key).is_some_and(Option::is_some) != existed {
                        return Err("Hudi MERGE action conflicts with record key existence".into());
                    }
                }
                table.upsert([batch]).await
            }
            _ => return Err("invalid Hudi write operation".into()),
        }
        .map_err(|e| e.to_string())?;
        Ok(())
    })
}

pub fn create_table(
    target: &str,
    secret: &[(String, String)],
    key: &str,
    merge_on_read: bool,
    schema: &Schema,
    rows: Option<RecordBatch>,
) -> Result<(), String> {
    let field = schema.field_with_name(key).map_err(|e| e.to_string())?;
    if !matches!(
        field.data_type(),
        DataType::Int32 | DataType::Int64 | DataType::Utf8
    ) {
        return Err("Hudi CREATE record key must be INTEGER, BIGINT or VARCHAR".into());
    }
    for field in schema.fields() {
        let name = field.name();
        let mut chars = name.chars();
        if name.starts_with("_hoodie_")
            || !chars
                .next()
                .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
            || !chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
        {
            return Err(format!("invalid Hudi field name '{name}'"));
        }
        if !matches!(
            field.data_type(),
            DataType::Boolean
                | DataType::Int32
                | DataType::Int64
                | DataType::Float32
                | DataType::Float64
                | DataType::Utf8
                | DataType::Binary
        ) {
            return Err(format!(
                "column '{name}' has an unsupported Hudi CREATE type"
            ));
        }
    }
    let schema = arrow_avro::schema::AvroSchema::try_from(schema).map_err(|e| e.to_string())?;
    if target.starts_with("s3://") {
        let target = S3WriteTarget::bind(target, secret)?;
        return crate::s3_ddl::create(target, key, merge_on_read, schema.json_string, rows);
    }
    create_local_table(target, key, merge_on_read, schema.json_string, rows)
}

pub(crate) async fn bootstrap_table(
    uri: &Url,
    key: &str,
    merge_on_read: bool,
    avro: String,
) -> Result<Table, String> {
    use hudi::config::table::TableTypeValue;
    let kind = if merge_on_read {
        TableTypeValue::MergeOnRead
    } else {
        TableTypeValue::CopyOnWrite
    };
    Table::create(uri.as_str())
        .with_table_name("records")
        .with_table_type(kind)
        .with_record_key_fields([key])
        .with_option("hoodie.table.create.schema", avro)
        .with_option("hoodie.table.duckdb.created", "true")
        .create()
        .await
        .map_err(|e| e.to_string())
}

/// Publish a local table with a directory rename after any first commit.
fn create_local_table(
    target: &str,
    key: &str,
    merge_on_read: bool,
    avro: String,
    rows: Option<RecordBatch>,
) -> Result<(), String> {
    use std::path::Path;

    let target = Path::new(target);
    let name = target
        .file_name()
        .ok_or("Hudi CREATE requires a new directory path")?;
    let parent = target
        .parent()
        .ok_or("Hudi CREATE requires an absolute local path")?;
    if !target.is_absolute() {
        return Err("Hudi CREATE requires an absolute local path".into());
    }
    let parent = std::fs::canonicalize(parent).map_err(|e| e.to_string())?;
    let target = parent.join(name);
    let identity = Url::from_directory_path(&target).map_err(|_| "invalid Hudi directory")?;
    let _lease = CopyWriteLease::acquire(identity.to_string())?;
    if std::fs::symlink_metadata(&target).is_ok() {
        return Err("Hudi CREATE target already exists".into());
    }
    let stage = tempfile::Builder::new()
        .prefix(".duckdb-hudi-create-")
        .tempdir_in(&parent)
        .map_err(|e| e.to_string())?;
    let uri =
        Url::from_directory_path(stage.path()).map_err(|_| "invalid Hudi staging directory")?;
    runtime().block_on(async {
        let mut table = bootstrap_table(&uri, key, merge_on_read, avro).await?;
        if let Some(rows) = rows.filter(|rows| rows.num_rows() > 0) {
            table.append([rows]).await.map_err(|e| e.to_string())?;
        }
        Ok::<_, String>(())
    })?;
    if std::fs::symlink_metadata(&target).is_ok() {
        return Err("Hudi CREATE target appeared during the write".into());
    }
    std::fs::rename(stage.path(), target).map_err(|e| e.to_string())
}

pub fn drop_table(target: &str, secret: &[(String, String)]) -> Result<(), String> {
    if target.starts_with("s3://") {
        return crate::s3_ddl::drop(S3WriteTarget::bind(target, secret)?);
    }
    drop_local_table(target)
}

pub(crate) fn check_table_owner(table: &Table) -> Result<(), String> {
    if table
        .hudi_options()
        .get("hoodie.table.duckdb.created")
        .map(String::as_str)
        != Some("true")
    {
        return Err("Hudi DROP requires a table created by DuckDB".to_string());
    }
    Ok(())
}

fn drop_local_table(target: &str) -> Result<(), String> {
    let path = std::path::Path::new(target);
    let metadata = std::fs::symlink_metadata(path).map_err(|e| e.to_string())?;
    if !path.is_absolute() || !metadata.file_type().is_dir() {
        return Err("Hudi DROP requires a local table directory, without a symlink".into());
    }
    let (mut builder, _lease) = bind_write_target(target, &[])?;
    runtime().block_on(async {
        let table = builder.build().await.map_err(|e| e.to_string())?;
        check_table_owner(&table)
    })?;
    let parent = path
        .parent()
        .ok_or("Hudi DROP requires a table directory with a parent")?;
    let trash = tempfile::Builder::new()
        .prefix(".duckdb-hudi-drop-")
        .tempdir_in(parent)
        .map_err(|e| e.to_string())?;
    // Unpublish atomically before cleaning the contents. If deletion fails,
    // the directory is already detached from the table's original path.
    std::fs::rename(path, trash.path().join("table")).map_err(|e| e.to_string())
}

pub fn write_layout(table: &Table) -> Result<(String, String), String> {
    let options = table.hudi_options();
    let property = |key: &str| options.get(key).map(String::as_str).unwrap_or_default();
    let key = property("hoodie.table.recordkey.fields");
    if !matches!(property("hoodie.table.version"), "8" | "9")
        || property("hoodie.populate.meta.fields") == "false"
        || key.is_empty()
        || key.contains(',')
    {
        return Err(
            "Hudi SQL mutations require a v8/v9 table with one record key and metadata fields"
                .to_string(),
        );
    }
    let ordering = property("hoodie.table.ordering.fields");
    let ordering = if ordering.is_empty() {
        property("hoodie.table.precombine.field")
    } else {
        ordering
    };
    let partitions = partition_fields(table);
    if !property("hoodie.table.partition.fields").is_empty() || !partitions.is_empty() {
        let supported = match property("hoodie.table.keygenerator.type") {
            "SIMPLE" => partitions.len() == 1,
            "COMPLEX" => uses_v9_complex_keys(table) && !partitions.is_empty(),
            _ => false,
        };
        let unique: HashSet<_> = partitions.iter().collect();
        if !property("hoodie.table.keygenerator.class").is_empty() {
            return Err(
                "Hudi partition mutations do not support hoodie.table.keygenerator.class".into(),
            );
        }
        if property("hoodie.datasource.write.drop.partition.columns").eq_ignore_ascii_case("true") {
            return Err(
                "Hudi partition mutations require hoodie.datasource.write.drop.partition.columns=false"
                    .into(),
            );
        }
        if unique.len() != partitions.len() || partitions.iter().any(String::is_empty) {
            return Err(
                "Hudi partition mutations require distinct, nonempty partition fields".into(),
            );
        }
        if !supported {
            return Err(
                "Hudi partition mutations require SIMPLE with one partition field \
                 or v9 COMPLEX with at least one partition field"
                    .into(),
            );
        }
        // The catalog treats these as immutable columns in UPDATE and MERGE.
        let mut fixed = Vec::new();
        if !ordering.is_empty() {
            fixed.push(ordering.to_owned());
        }
        fixed.extend(partitions);
        return Ok((key.to_owned(), fixed.join(",")));
    }
    Ok((key.to_owned(), ordering.to_owned()))
}

/// A store's identity: its root (scheme, authority and bucket) and the storage
/// options it is built from, sorted.
type StoreKey = (String, Vec<(String, String)>);

type SharedStores = HashMap<StoreKey, Arc<dyn ObjectStore>>;

/// Distinct stores kept before the cache starts over, so rotating credentials
/// in a long-running process does not keep every old store alive.
const MAX_SHARED_STORES: usize = 64;

/// One object store, with its connection pool and credential cache, per
/// [`StoreKey`], shared by the remote tables the process opens under that root
/// with those options.
static SHARED_STORES: OnceLock<Mutex<SharedStores>> = OnceLock::new();

/// The store for `url` built from `options`, from [`SHARED_STORES`]. A GCS
/// store is built afresh each time: it reads its credentials file once, when
/// built, and a cached one would miss a new login or a rotated key.
fn shared_object_store(
    url: &Url,
    root: String,
    options: HashMap<String, String>,
) -> Result<Arc<dyn ObjectStore>, String> {
    let mut sorted: Vec<(String, String)> = options.into_iter().collect();
    sorted.sort();
    let build = |options: &[(String, String)]| {
        build_object_store(url, options.iter().cloned())
            .map_err(|e| format!("failed to create storage for {url}: {e}"))
    };
    if matches!(
        ObjectStoreScheme::parse(url),
        Ok((ObjectStoreScheme::GoogleCloudStorage, _))
    ) {
        return build(&sorted);
    }
    let key = (root, sorted);
    let stores = SHARED_STORES.get_or_init(|| Mutex::new(HashMap::new()));
    if let Some(store) = stores
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .get(&key)
    {
        return Ok(store.clone());
    }
    let store = build(&key.1)?;
    let mut stores = stores.lock().unwrap_or_else(PoisonError::into_inner);
    Ok(insert_bounded(&mut stores, key, store))
}

/// Keeps the first store inserted under `key` and returns it.
fn insert_bounded(
    stores: &mut SharedStores,
    key: StoreKey,
    store: Arc<dyn ObjectStore>,
) -> Arc<dyn ObjectStore> {
    if stores.len() >= MAX_SHARED_STORES && !stores.contains_key(&key) {
        stores.clear();
    }
    stores.entry(key).or_insert(store).clone()
}

/// The store hudi-rs would build for `table` from the same options, or `None`
/// where it cannot be built here.
fn own_object_store(table: &Table, open_opts: &[(String, String)]) -> Option<Arc<dyn ObjectStore>> {
    let options = fallback_storage_options(open_opts, std::env::vars());
    build_object_store(&table.base_url(), options).ok()
}

fn build_object_store(
    url: &Url,
    options: impl IntoIterator<Item = (String, String)>,
) -> object_store::Result<Arc<dyn ObjectStore>> {
    if matches!(
        ObjectStoreScheme::parse(url)?,
        (ObjectStoreScheme::AmazonS3, _)
    ) {
        return Ok(Arc::new(crate::s3::build_s3(url, options)?));
    }
    object_store::parse_url_opts(url, options).map(|(store, _)| Arc::from(store))
}

/// The storage options hudi-rs's table builder resolves: every option that is
/// not a `hoodie.` config, then, without overriding those, `HOODIE_ENV_*`
/// variables (`_DOT_` as `.`) and the cloud credential variables, lowercased.
fn fallback_storage_options(
    open_opts: &[(String, String)],
    env: impl IntoIterator<Item = (String, String)>,
) -> HashMap<String, String> {
    let mut options: HashMap<String, String> = open_opts
        .iter()
        .filter(|(k, _)| !k.starts_with("hoodie."))
        .cloned()
        .collect();
    for (key, value) in env {
        let key = if let Some(stripped) = key.strip_prefix("HOODIE_ENV_") {
            stripped.replace("_DOT_", ".").to_ascii_lowercase()
        } else if Storage::CLOUD_STORAGE_PREFIXES
            .iter()
            .any(|prefix| key.starts_with(prefix))
        {
            key.to_ascii_lowercase()
        } else {
            continue;
        };
        options.entry(key).or_insert(value);
    }
    options
}

/// Tells whether a table opened earlier still matches storage, by the names
/// and sizes of the files in its active timeline directory: every commit,
/// rollback, clean or archival adds, removes or writes one, and listing the
/// directory is one storage request against the config, timeline and schema
/// reads of an open.
pub struct TimelineMarker {
    lister: TimelineLister,
    dir: String,
    files: Mutex<Option<Vec<(String, u64)>>>,
}

/// Lists the timeline directory through the store the table was opened with,
/// so the check reuses its connections and credentials, or through a storage
/// of its own for a table hudi-rs built its store for.
enum TimelineLister {
    Store(Arc<dyn ObjectStore>, object_store::path::Path),
    Storage(Arc<Storage>),
}

/// The path of `relative` under the table in the store the table was opened
/// with, addressed the way hudi-rs addresses that store.
fn store_path(base_url: &Url, relative: &str) -> Result<object_store::path::Path, String> {
    join_url_segments(base_url, &[relative])
        .ok()
        .and_then(|url| object_store::path::Path::from_url_path(url.path()).ok())
        .ok_or_else(|| format!("hudi: cannot address {relative} under {base_url}"))
}

impl TimelineMarker {
    pub fn new(opened: &OpenedTable) -> Result<Self, String> {
        let table = &opened.table;
        let configs = Arc::new(HudiConfigs::new(table.hudi_options()));
        let dir = active_timeline_dir(&configs)?;
        let lister = match &opened.store {
            Some(store) => {
                TimelineLister::Store(store.clone(), store_path(&table.base_url(), &dir)?)
            }
            None => TimelineLister::Storage(
                Storage::new(Arc::new(table.storage_options()), configs)
                    .map_err(|e| format!("hudi: cannot reach the table storage: {e}"))?,
            ),
        };
        Ok(Self {
            lister,
            dir,
            files: Mutex::new(None),
        })
    }

    /// Whether `table` still matches its timeline. The first call records the
    /// listing, provided the commits it shows are the ones `table` loaded: a
    /// listing with other commits means one landed during the open. Later calls
    /// compare the listing with that record. A table that loaded no commit is
    /// never current, since an empty listing (say, of a directory that does not
    /// exist) would match it.
    pub fn is_current(&self, table: &Table) -> Result<bool, String> {
        let loaded: BTreeSet<&str> = table
            .get_timeline()
            .completed_commits
            .iter()
            .map(|instant| instant.timestamp.as_str())
            .collect();
        if loaded.is_empty() {
            return Ok(false);
        }
        let files = self.list()?;
        let mut recorded = self.files.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(previous) = recorded.as_ref() {
            return Ok(*previous == files);
        }
        let listed: BTreeSet<String> = files
            .iter()
            .filter_map(|(name, _)| name.parse::<Instant>().ok())
            .filter(|instant| {
                instant.state == State::Completed
                    && DEFAULT_LOADING_ACTIONS.contains(&instant.action)
            })
            .map(|instant| instant.timestamp)
            .collect();
        if !listed.iter().map(String::as_str).eq(loaded.iter().copied()) {
            return Ok(false);
        }
        *recorded = Some(files);
        Ok(true)
    }

    fn list(&self) -> Result<Vec<(String, u64)>, String> {
        let failed = |e: &dyn std::fmt::Display| format!("failed to list the Hudi timeline: {e}");
        let mut files: Vec<(String, u64)> = match &self.lister {
            TimelineLister::Store(store, dir) => runtime()
                .block_on(store.list_with_delimiter(Some(dir)))
                .map_err(|e| failed(&e))?
                .objects
                .into_iter()
                .filter_map(|meta| Some((meta.location.filename()?.to_string(), meta.size)))
                .filter(|(name, _)| !name.ends_with(".crc"))
                .collect(),
            TimelineLister::Storage(storage) => runtime()
                .block_on(storage.list_files(Some(self.dir.as_str())))
                .map_err(|e| failed(&e))?
                .into_iter()
                .map(|file| (file.name, file.size))
                .collect(),
        };
        files.sort_unstable();
        Ok(files)
    }
}

/// The active timeline directory, chosen the way hudi-rs's timeline builder
/// chooses it, which it does not expose.
fn active_timeline_dir(configs: &HudiConfigs) -> Result<String, String> {
    let layout_two = match configs.get(HudiTableConfig::TableVersion) {
        Err(_) => false,
        Ok(version) => {
            let version: isize = version.into();
            let layout = configs
                .try_get(HudiTableConfig::TimelineLayoutVersion)
                .map_err(|e| format!("hudi: {e}"))?
                .map(isize::from)
                .unwrap_or(if version >= 8 { 2 } else { 1 });
            layout == 2
        }
    };
    if layout_two {
        let path: String = configs.get_or_default(HudiTableConfig::TimelinePath).into();
        Ok(format!("{HUDI_METADATA_DIR}/{path}"))
    } else {
        Ok(HUDI_METADATA_DIR.to_string())
    }
}

/// The schema `read_hudi` declares for a table: the data columns, preceded by
/// the Hudi meta fields when the table populates them, every field nullable.
pub fn read_schema(table: &Table) -> Result<SchemaRef, String> {
    runtime().block_on(async {
        // Slices carry the meta fields exactly when the table populates them.
        let populates_meta_fields = table
            .hudi_options()
            .get("hoodie.populate.meta.fields")
            .is_none_or(|v| !v.eq_ignore_ascii_case("false"));
        let schema = if populates_meta_fields {
            table.get_schema_with_meta_fields().await
        } else {
            table.get_schema().await
        }
        .map_err(|e| format!("failed to read Hudi schema: {e}"))?;
        let fields: Vec<Field> = schema
            .fields()
            .iter()
            .map(|f| f.as_ref().clone().with_nullable(true))
            .collect();
        Ok(Arc::new(Schema::new(fields)))
    })
}

/// Read a Hudi table's rows via the kernel's `Table::read` using the parsed query
/// arguments, returning the (possibly zero) non-empty `RecordBatch`es. The tests
/// use it as the reference for the fixtures.
pub fn hudi_read_batches(uri: &str, args: &HudiQueryArgs) -> Result<Vec<RecordBatch>, String> {
    let opened = open_table(uri, args.hudi_options.clone(), None)?;
    let options = read_options_for(args)?;
    runtime().block_on(async {
        let batches = opened
            .table
            .read(&options)
            .await
            .map_err(|e| format!("Hudi read failed: {e}"))?;
        Ok(batches.into_iter().filter(|b| b.num_rows() > 0).collect())
    })
}

/// A planned `read_hudi` scan: the file slices the query reads after partition
/// and file pruning, and a reader that carries its timestamps. No rows are read
/// until a slice is streamed.
pub struct ScanPlan {
    reader: tokio::sync::OnceCell<FileGroupReader>,
    deferred: Option<Box<(TableBuilder, Vec<Instant>, ReadOptions)>>,
    pub slices: Vec<FileSlice>,
    /// The filters the slices were pruned with; every slice stream masks its
    /// rows with them too.
    pub filters: Vec<FilterSpec>,
    single_base_file: Option<SingleBaseFile>,
}

/// The one file of a plan that keeps a single slice made of a parquet base
/// file alone: every row the plan returns is then a row of that file.
struct SingleBaseFile {
    store: Arc<dyn ObjectStore>,
    path: ObjectPath,
    size: u64,
    footer: OnceLock<Option<Arc<ParquetMetaData>>>,
}

/// The values of one column across every row a plan can return.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ColumnRange {
    pub min: i64,
    pub max: i64,
    /// `None` when a row group does not report its null count.
    pub null_count: Option<u64>,
}

impl ScanPlan {
    /// Distinct partition paths among the kept slices.
    pub fn partition_count(&self) -> usize {
        let mut paths: Vec<&str> = self
            .slices
            .iter()
            .map(|s| s.partition_path.as_str())
            .collect();
        paths.sort_unstable();
        paths.dedup();
        paths.len()
    }

    /// The kernel's row count of the kept slices' base files when every one
    /// reports one, `None` otherwise, and `Some(0)` for a plan that keeps no
    /// slice. The kernel extrapolates each count from the file size and one
    /// sampled footer, exact only where it read the file's footer for pruning,
    /// so it can be far off for small files; it leaves the count at 0 when it
    /// has no estimate, so a base file counting no rows is taken as one
    /// without a count.
    pub fn row_estimate(&self) -> Option<i64> {
        let mut total = 0i64;
        for slice in &self.slices {
            let n = slice
                .base_file
                .as_ref()?
                .file_metadata
                .as_ref()?
                .num_records;
            if n <= 0 {
                return None;
            }
            total = total.saturating_add(n);
        }
        Some(total)
    }

    /// The range of `column`, declared as `declared`, when the plan reads one
    /// parquet base file whose footer bounds every row group's values of it.
    /// Only integer and date columns stored exactly as declared qualify, since
    /// their footer bounds are exact. `None` whenever that cannot be shown,
    /// including when the footer cannot be read.
    pub fn column_range(&self, column: &str, declared: &DataType) -> Option<ColumnRange> {
        let file = self.single_base_file.as_ref()?;
        let footer = file
            .footer
            .get_or_init(|| {
                // The reader hudi-rs reads base files with.
                #[allow(deprecated)]
                let mut reader =
                    ParquetObjectReader::new(Arc::clone(&file.store), file.path.clone())
                        .with_file_size(file.size)
                        .with_footer_size_hint(FOOTER_READ_SIZE);
                runtime().block_on(reader.get_metadata(None)).ok()
            })
            .as_ref()?;
        footer_column_range(footer, column, declared)
    }
}

/// How many trailing bytes a footer read fetches at first, enough for the
/// footer of a file with a few hundred columns in one request.
const FOOTER_READ_SIZE: usize = 64 * 1024;

/// Whether a parquet leaf column stores `declared` values exactly, in an
/// encoding whose footer min/max are exact signed bounds.
fn stores_exactly(
    physical: PhysicalType,
    logical: Option<&LogicalType>,
    converted: ConvertedType,
    declared: &DataType,
) -> bool {
    let integer = |bits: i8| match logical {
        None => {
            matches!(converted, ConvertedType::NONE)
                || (bits == 32 && converted == ConvertedType::INT_32)
                || (bits == 64 && converted == ConvertedType::INT_64)
        }
        Some(LogicalType::Integer(int)) => int.bit_width == bits && int.is_signed,
        Some(_) => false,
    };
    match (declared, physical) {
        (DataType::Int32, PhysicalType::INT32) => integer(32),
        (DataType::Int64, PhysicalType::INT64) => integer(64),
        (DataType::Date32, PhysicalType::INT32) => match logical {
            None => converted == ConvertedType::DATE,
            Some(logical) => matches!(logical, LogicalType::Date),
        },
        _ => false,
    }
}

/// The range [`ScanPlan::column_range`] describes, from one file's footer.
fn footer_column_range(
    footer: &ParquetMetaData,
    column: &str,
    declared: &DataType,
) -> Option<ColumnRange> {
    let file_metadata = footer.file_metadata();
    let schema = file_metadata.schema_descr();
    let index = (0..schema.num_columns()).find(|&i| {
        let leaf = schema.column(i);
        let parts = leaf.path().parts();
        parts.len() == 1 && parts[0] == column
    })?;
    let descriptor = schema.column(index);
    if !stores_exactly(
        descriptor.physical_type(),
        descriptor.logical_type_ref(),
        descriptor.converted_type(),
        declared,
    ) {
        return None;
    }
    let mut range: Option<(i64, i64)> = None;
    let mut null_count = Some(0u64);
    for row_group in footer.row_groups() {
        if row_group.num_rows() == 0 {
            continue;
        }
        let stats = row_group.column(index).statistics()?;
        // A corrupt footer can claim more nulls than the row group has rows,
        // and summing unchecked could wrap a huge pair back to zero — which
        // the C++ side would then report to the optimizer as "no nulls".
        // Either corruption makes the whole range unknown; a group with no
        // null count at all (optional in third-party writers) leaves the
        // total unknown too, like the old `zip` semantics.
        let group_nulls = stats.null_count_opt();
        match group_nulls {
            Some(n) if n <= row_group.num_rows() as u64 => {
                null_count = null_count.and_then(|total| total.checked_add(n));
            }
            Some(_) => return None,
            None => null_count = None,
        }
        let bounds = match stats {
            Statistics::Int32(s) => s
                .min_opt()
                .zip(s.max_opt())
                .map(|(a, b)| (i64::from(*a), i64::from(*b))),
            Statistics::Int64(s) => s.min_opt().zip(s.max_opt()).map(|(a, b)| (*a, *b)),
            _ => return None,
        };
        let all_null = group_nulls == Some(row_group.num_rows() as u64);
        match bounds {
            Some(_) if !stats.min_is_exact() || !stats.max_is_exact() => return None,
            Some((lo, hi)) => {
                range = Some(range.map_or((lo, hi), |(a, b)| (a.min(lo), b.max(hi))));
            }
            // A row group of nulls only has no bounds to add.
            None if all_null => {}
            None => return None,
        }
    }
    let (min, max) = range?;
    Some(ColumnRange {
        min,
        max,
        null_count,
    })
}

/// The plan's file when it keeps one slice of a parquet base file and no log
/// file, with the size the plan found for it.
fn single_base_file(opened: &OpenedTable, slices: &[FileSlice]) -> Option<SingleBaseFile> {
    let [slice] = slices else {
        return None;
    };
    if !slice.log_files.is_empty() {
        return None;
    }
    let base = slice.base_file.as_ref()?;
    if !base.extension.eq_ignore_ascii_case("parquet") {
        return None;
    }
    let size = base.file_metadata.as_ref().map_or(0, |m| m.size);
    if size == 0 {
        return None;
    }
    let relative = slice.base_file_relative_path().ok().flatten()?;
    let url = join_url_segments(&opened.table.base_url(), &[relative.as_str()]).ok()?;
    Some(SingleBaseFile {
        store: Arc::clone(opened.footer_store.as_ref()?),
        path: ObjectPath::from_url_path(url.path()).ok()?,
        size,
        footer: OnceLock::new(),
    })
}

/// The object path and size of every base file of `slices` the plan found a
/// size for, keyed the way the table's storage reads them. A log file's size
/// is left to the engine, since the log reader stops at the size it is given.
fn planned_base_file_sizes(table: &Table, slices: &[FileSlice]) -> Vec<(ObjectPath, u64)> {
    let base_url = table.base_url();
    let path_of = |relative: &str| {
        let url = join_url_segments(&base_url, &[relative]).ok()?;
        ObjectPath::from_url_path(url.path()).ok()
    };
    let mut files = Vec::new();
    for slice in slices {
        if let Some(base) = &slice.base_file {
            let size = base.file_metadata.as_ref().map_or(0, |m| m.size);
            if let (Some(relative), true) =
                (slice.base_file_relative_path().ok().flatten(), size > 0)
            {
                files.extend(path_of(&relative).map(|path| (path, size)));
            }
        }
    }
    files
}

// hudi-rs 0.7 casts old column_stats bounds to the current type even when
// ordering changes (apache/hudi-rs#1279). Until #1300 ships, pass only
// partition and stable metadata predicates to file selection on such tables.
// slice_read_options still applies every original predicate to the rows.
async fn guard_stats_pruning(table: &Table, filters: &mut Vec<Filter>) {
    if filters.is_empty() || !table.is_metadata_table_enabled() {
        return;
    }
    let indexes = table.get_metadata_table_partitions();
    if !indexes.iter().any(|p| p == "column_stats") {
        return;
    }
    let config = &table.hudi_configs;
    let partitions: Vec<String> = config
        .get_or_default(HudiTableConfig::PartitionFields)
        .into();
    // A simple string key is stored verbatim. Ask the record index about
    // the fixed-type metadata field, never the evolving data column. Avoid
    // guessing the encoding of composite or custom keys.
    let raw = |key: HudiTableConfig| config.get_raw(key.as_ref());
    let key = raw(HudiTableConfig::RecordKeyFields).unwrap_or_default();
    let simple_lookup = |f: &Filter| {
        f.field == key
            && matches!(
                f.operator,
                hudi::expr::ExprOperator::Eq | hudi::expr::ExprOperator::In
            )
    };
    let use_index = indexes.iter().any(|p| p == "record_index")
        && raw(HudiTableConfig::KeyGeneratorClass).is_none()
        && raw(HudiTableConfig::KeyGeneratorType) == Some("SIMPLE")
        && raw(HudiTableConfig::PopulatesMetaFields).is_none_or(|v| v.eq_ignore_ascii_case("true"))
        && !key.contains(',')
        && filters.iter().any(simple_lookup)
        && table.get_schema().await.is_ok_and(|schema| {
            schema.field_with_name(key).is_ok_and(|f| {
                matches!(
                    f.data_type(),
                    DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
                )
            })
        });
    filters.retain_mut(|f| {
        if partitions.contains(&f.field)
            || matches!(
                f.field.as_str(),
                "_hoodie_record_key" | "_hoodie_partition_path"
            )
        {
            return true;
        }
        if use_index && simple_lookup(f) {
            f.field = "_hoodie_record_key".into();
            return true;
        }
        false
    });
}

/// Resolve the slices and reader of the read that `args` and `filters` describe.
pub fn plan_scan(
    opened: &OpenedTable,
    args: &HudiQueryArgs,
    filters: Vec<FilterSpec>,
) -> Result<ScanPlan, String> {
    let args = HudiQueryArgs {
        hudi_options: opened.hudi_options.clone(),
        ..args.clone()
    };
    let mut options = read_options_for(&args)?;
    // Set directly rather than through `with_filters`, which takes one literal
    // per filter and re-splits it on commas.
    options.filters = filters
        .iter()
        .map(FilterSpec::to_kernel)
        .collect::<Result<Vec<_>, _>>()?;
    let table = &opened.table;
    let _planning = opened
        .plan_lock
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    runtime().block_on(async {
        guard_stats_pruning(table, &mut options.filters).await;
        let slices = table
            .get_file_slices(&options)
            .await
            .map_err(|e| format!("failed to plan Hudi read: {e}"))?;
        if let Some(store) = &opened.engine_store {
            store.offer_sizes(planned_base_file_sizes(table, &slices));
        }
        // The reader resolves the snapshot or incremental bounds from `options`
        // and applies the commit-time filter of an incremental read per batch.
        let reader = tokio::sync::OnceCell::new();
        let deferred = if let Some(builder) = &opened.data_builder {
            Some(Box::new((
                builder.clone(),
                table.timeline.completed_commits.clone(),
                options,
            )))
        } else {
            let value = make_reader(table, &options).await?;
            reader
                .set(value)
                .map_err(|_| "reader already initialized")?;
            None
        };
        let single_base_file = if deferred.is_none() {
            single_base_file(opened, &slices)
        } else {
            None
        };
        Ok(ScanPlan {
            reader,
            deferred,
            slices,
            filters,
            single_base_file,
        })
    })
}

/// The read options one slice is streamed with: the plan's filters as a row
/// mask, the projection, and the batch size.
pub fn slice_read_options(
    plan: &ScanPlan,
    columns: &[String],
    batch_size: usize,
) -> Result<ReadOptions, String> {
    let mut options = ReadOptions::new()
        .with_batch_size(batch_size)
        .map_err(|e| format!("hudi_scan: {e}"))?
        .with_projection(columns.iter().cloned());
    options.filters = plan
        .filters
        .iter()
        .map(FilterSpec::to_kernel)
        .collect::<Result<Vec<_>, _>>()?;
    Ok(options)
}

async fn make_reader(table: &Table, options: &ReadOptions) -> Result<FileGroupReader, String> {
    table
        .create_file_group_reader_with_options(Some(options), std::iter::empty::<(&str, &str)>())
        .await
        .map_err(|e| format!("failed to create Hudi reader: {e}"))
}

/// Open the stream of one slice's merged rows.
pub async fn open_slice_stream(
    plan: &ScanPlan,
    slice: &FileSlice,
    options: &ReadOptions,
) -> Result<BoxStream<'static, hudi::error::Result<RecordBatch>>, String> {
    plan.reader
        .get_or_try_init(|| async {
            let (builder, commits, options) = plan.deferred.as_deref().ok_or("missing reader")?;
            let table = builder.clone().build().await.map_err(|e| e.to_string())?;
            if &table.timeline.completed_commits != commits {
                return Err(
                    "Hudi snapshot changed after budget check; retry the statement".to_owned(),
                );
            }
            make_reader(&table, options).await
        })
        .await?
        .read_file_slice_stream(slice, options)
        .await
        .map_err(|e| format!("Hudi read failed: {e}"))
}

/// Shape a kernel batch as `schema`: columns picked by name, in its order, cast
/// where the file's type differs from the declared one.
pub fn align_batch(batch: &RecordBatch, schema: &SchemaRef) -> Result<RecordBatch, String> {
    align_batch_with(batch, schema, false)
}

/// Whether `actual` carries the same values as the declared type in another
/// encoding a consumer can take as is instead of paying for a cast: a `Utf8`
/// column as a view, large or dictionary array, or a `Decimal128` column as a
/// `Decimal64` of the same precision and scale.
fn is_same_values_encoding(declared: &DataType, actual: &DataType) -> bool {
    match (declared, actual) {
        (DataType::Utf8, DataType::Utf8View | DataType::LargeUtf8) => true,
        (DataType::Utf8, DataType::Dictionary(_, value)) => matches!(**value, DataType::Utf8),
        (DataType::Decimal128(p, s), DataType::Decimal64(ap, r#as)) => p == ap && s == r#as,
        _ => false,
    }
}

/// [`align_batch`], optionally keeping a column's encoding where it carries
/// the declared values in another form (see [`is_same_values_encoding`]).
/// The result's schema then carries the kept encodings.
pub fn align_batch_with(
    batch: &RecordBatch,
    schema: &SchemaRef,
    keep_encodings: bool,
) -> Result<RecordBatch, String> {
    let mut fields = Vec::with_capacity(schema.fields().len());
    let columns = schema
        .fields()
        .iter()
        .map(|field| {
            let column = batch.column_by_name(field.name()).ok_or_else(|| {
                format!("hudi_scan: a file slice has no column {:?}", field.name())
            })?;
            if column.data_type() == field.data_type()
                || (keep_encodings
                    && is_same_values_encoding(field.data_type(), column.data_type()))
            {
                fields.push(
                    field
                        .as_ref()
                        .clone()
                        .with_data_type(column.data_type().clone()),
                );
                Ok(column.clone())
            } else {
                fields.push(field.as_ref().clone());
                arrow_cast::cast(column, field.data_type())
                    .map_err(|e| format!("hudi_scan: cannot cast column {:?}: {e}", field.name()))
            }
        })
        .collect::<Result<Vec<_>, String>>()?;
    let options =
        arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    RecordBatch::try_new_with_options(Arc::new(Schema::new(fields)), columns, &options)
        .map_err(|e| format!("hudi_scan: {e}"))
}

// ── hudi_info(path) / hudi_files(path) ───────────────────────────────────────

/// One file slice rendered for `hudi_files` output.
fn file_slice_line(uri: &str, fs: &FileSlice) -> String {
    let base = fs
        .base_file
        .as_ref()
        .map(|b| {
            let partition = fs.partition_path.trim_end_matches('/');
            if partition.is_empty() {
                b.file_name()
            } else {
                format!("{partition}/{}", b.file_name())
            }
        })
        .unwrap_or_else(|| format!("(log-only, file_id={})", fs.file_id()));
    let logs = fs.log_files.len();
    let kind = match (fs.base_file.is_some(), fs.has_log_file()) {
        (true, true) => "MOR",
        (true, false) => "COW",
        (false, _) => "LOG",
    };
    let size = fs.total_size_bytes();
    format!("{uri}/{base}\t{kind}\t{size}\t{logs} log")
}

/// A timeline with no completed commits is a known snapshot. Its nonempty,
/// non-timestamp token lets write_table recheck it under the write lease and
/// reject a plan if another writer committed first. Unknown stays unwritable.
pub fn table_snapshot_id(table: &Table) -> String {
    match table.get_timeline().get_latest_commit_timestamp() {
        Ok(timestamp) => timestamp,
        Err(hudi::error::CoreError::TimelineNoCommit) => "no_commit".into(),
        Err(_) => "unknown".into(),
    }
}

/// Collect a table's summary line and file list via the kernel.
pub fn table_metadata(uri: &str, table: &Table) -> Result<(String, Vec<String>), String> {
    runtime().block_on(async {
        let timeline = table.get_timeline();
        let latest = timeline
            .get_latest_commit_timestamp()
            .unwrap_or_else(|_| "unknown".into());
        let n_commits = timeline.completed_commits.len();

        let slices = table
            .get_file_slices(&ReadOptions::new())
            .await
            .map_err(|e| format!("failed to read Hudi file slices at {uri}: {e}"))?;
        let files = slices
            .iter()
            .map(|fs| file_slice_line(uri, fs))
            .collect::<Vec<_>>();
        let n_files = files.len();

        // Table type + base file format from the resolved table config (falling
        // back to the first base file's extension when the config key is absent).
        let table_type = table.table_type();
        let base_format = table
            .hudi_options()
            .get("hoodie.table.base.file.format")
            .cloned()
            .or_else(|| {
                slices
                    .iter()
                    .find_map(|fs| fs.base_file.as_ref().map(|b| b.extension.clone()))
            })
            .unwrap_or_else(|| "?".into());

        let info = format!(
            "Hudi table: type={table_type} base_format={base_format} \
             latest_commit={latest} commits={n_commits} files={n_files}"
        );
        Ok((info, files))
    })
}

// ── hudi_mdt(uri) / hudi_commits(uri) / hudi_stats(uri) ─────────────────────

/// `hudi_mdt(uri)`: the table's `files` index as rows, one per data file
/// (`partition_path`, `file_name`, `size`, `is_deleted`). Hudi's `files` index
/// stores, per partition, a map `file_name -> {size, isDeleted}`; this reads that
/// partition through the public kernel API and decodes the map into flat rows.
///
/// Decoded rather than dumped raw because every MDT record's payload is an Avro
/// union of records, which neither hudi-rs's `avro_to_arrow` nor DuckDB's
/// Arrow import can take as is.
///
/// Errors cleanly when the table has no metadata table enabled.
pub fn mdt_batches(table: &Table) -> Result<Vec<RecordBatch>, String> {
    use arrow::array::{Array, BooleanArray, Int64Array, MapArray, StringArray};

    runtime().block_on(async {
        if !table.is_metadata_table_enabled() {
            return Err("hudi_mdt: table has no metadata table enabled (hoodie.metadata.enable=false or absent)".into());
        }
        // `&[]` = every key = the whole `files` partition: one batch carrying the
        // HoodieMetadataRecord schema (a nullable `filesystemMetadata` map per row).
        let batch = table
            .read_metadata_table_files_partition_arrow(&[])
            .await
            .map_err(|e| format!("Hudi metadata-table (files partition) read failed: {e}"))?;
        let raw = [batch];

        let mut partition_path: Vec<String> = Vec::new();
        let mut file_name: Vec<String> = Vec::new();
        let mut size: Vec<i64> = Vec::new();
        let mut is_deleted: Vec<bool> = Vec::new();

        for batch in &raw {
            let Some(key_col) = batch.column_by_name("key") else {
                return Err("hudi_mdt: files-partition record is missing the `key` column".into());
            };
            let Some(fs_col) = batch.column_by_name("filesystemMetadata") else {
                return Err("hudi_mdt: files-partition record is missing the `filesystemMetadata` column".into());
            };
            let keys = key_col.as_any().downcast_ref::<StringArray>()
                .ok_or("hudi_mdt: `key` column is not a string array")?;
            let maps = fs_col.as_any().downcast_ref::<MapArray>()
                .ok_or("hudi_mdt: `filesystemMetadata` column is not a map array")?;

            for i in 0..batch.num_rows() {
                if maps.is_null(i) || keys.is_null(i) {
                    continue;
                }
                let part = keys.value(i).to_string();
                // The map value is a struct { size: Int64, isDeleted: Bool }; MapArray::value
                // returns that {key, value} struct as a StructArray.
                let entry = maps.value(i);
                let entry_keys = entry.column(0).as_any().downcast_ref::<StringArray>()
                    .ok_or("hudi_mdt: files-map keys are not strings")?;
                let entry_vals = entry.column(1)
                    .as_any().downcast_ref::<arrow::array::StructArray>()
                    .ok_or("hudi_mdt: files-map values are not a struct")?;
                let v_size = entry_vals.column(0).as_any().downcast_ref::<Int64Array>()
                    .ok_or("hudi_mdt: files-map `size` is not Int64")?;
                let v_del = entry_vals.column(1).as_any().downcast_ref::<BooleanArray>()
                    .ok_or("hudi_mdt: files-map `isDeleted` is not Boolean")?;
                for j in 0..entry.len() {
                    partition_path.push(part.clone());
                    file_name.push(entry_keys.value(j).to_string());
                    size.push(v_size.value(j));
                    is_deleted.push(v_del.value(j));
                }
            }
        }

        let schema = mdt_schema();
        let cols: Vec<arrow::array::ArrayRef> = vec![
            Arc::new(StringArray::from(partition_path)),
            Arc::new(StringArray::from(file_name)),
            Arc::new(Int64Array::from(size)),
            Arc::new(BooleanArray::from(is_deleted)),
        ];
        let flat = RecordBatch::try_new(Arc::new(schema), cols)
            .map_err(|e| format!("failed to build hudi_mdt (files index) batch: {e}"))?;
        Ok(vec![flat])
    })
}

/// The result schema of `hudi_mdt`: one row per file in the table's files
/// metadata table.
fn mdt_schema() -> Schema {
    Schema::new(vec![
        Field::new("partition_path", DataType::Utf8, false),
        Field::new("file_name", DataType::Utf8, false),
        Field::new("size", DataType::Int64, false),
        Field::new("is_deleted", DataType::Boolean, false),
    ])
}

/// The result schema of `hudi_commits`: one row per completed commit.
fn commits_schema() -> Schema {
    Schema::new(vec![
        Field::new("timestamp", DataType::Utf8, false),
        Field::new("action", DataType::Utf8, false),
        Field::new("completion", DataType::Utf8, true),
        Field::new("epoch_millis", DataType::Int64, false),
    ])
}

/// The result schema of `hudi_stats`: one row per (data file, column).
fn stats_schema() -> Schema {
    Schema::new(vec![
        Field::new("file", DataType::Utf8, false),
        Field::new("column", DataType::Utf8, false),
        Field::new("data_type", DataType::Utf8, false),
        Field::new("min_value", DataType::Utf8, true),
        Field::new("max_value", DataType::Utf8, true),
        Field::new("num_rows", DataType::Int64, false),
    ])
}

/// `hudi_commits(uri)`: the table's commit timeline as rows (one per completed
/// commit): `timestamp`, `action` (commit/deltacommit/replacecommit/…),
/// `completion` (v8+ completion instant, NULL otherwise), `epoch_millis`.
pub fn commits_batches(table: &Table) -> Result<Vec<RecordBatch>, String> {
    use arrow::array::{Int64Array, StringArray};

    let commits = table.get_timeline().completed_commits.clone();

    let ts: Vec<String> = commits.iter().map(|c| c.timestamp.clone()).collect();
    let action: Vec<String> = commits
        .iter()
        .map(|c| c.action.as_ref().to_string())
        .collect();
    let completion: Vec<Option<String>> = commits
        .iter()
        .map(|c| c.completion_timestamp.clone())
        .collect();
    let epoch: Vec<i64> = commits.iter().map(|c| c.epoch_millis).collect();

    let schema = commits_schema();
    let cols: Vec<arrow::array::ArrayRef> = vec![
        Arc::new(StringArray::from(ts)),
        Arc::new(StringArray::from(action)),
        Arc::new(StringArray::from(completion)),
        Arc::new(Int64Array::from(epoch)),
    ];
    let batch = RecordBatch::try_new(Arc::new(schema), cols)
        .map_err(|e| format!("failed to build hudi_commits batch: {e}"))?;
    Ok(vec![batch])
}

/// `BoxFuture<'a, parquet::Result<Bytes>>` spelled without the `futures` crate.
type ParquetSuffixFuture<'a> = std::pin::Pin<
    Box<dyn std::future::Future<Output = parquet::errors::Result<bytes::Bytes>> + Send + 'a>,
>;

/// In-memory byte source for a parquet footer fetch. `hudi::storage::StorageReader`
/// is private to hudi-core, so each file is pulled via the public
/// `Storage::get_file_data` (which honours the table's object-store options)
/// and the footer is sliced out of the resident bytes.
struct FooterSource {
    bytes: bytes::Bytes,
}

impl parquet::arrow::async_reader::MetadataFetch for &mut FooterSource {
    fn fetch(&mut self, range: std::ops::Range<u64>) -> ParquetSuffixFuture<'_> {
        let len = self.bytes.len() as u64;
        let start = range.start.min(len) as usize;
        let end = range.end.min(len) as usize;
        let slice = self.bytes.slice(start..end);
        Box::pin(async move { Ok(slice) })
    }
}

impl parquet::arrow::async_reader::MetadataSuffixFetch for &mut FooterSource {
    fn fetch_suffix(&mut self, suffix: usize) -> ParquetSuffixFuture<'_> {
        let slice = self.bytes.slice(self.bytes.len().saturating_sub(suffix)..);
        Box::pin(async move { Ok(slice) })
    }
}

/// One `hudi_stats` row: file, column, data type, min, max, row count.
type StatsRow = (String, String, String, Option<String>, Option<String>, i64);

/// One parquet footer's file-level column stats, as flat rows.
fn footer_stats_rows(
    file: &str,
    container: &hudi::statistics::StatisticsContainer,
) -> Vec<StatsRow> {
    let num_rows = container.num_rows.unwrap_or(0);
    let mut names: Vec<&String> = container.columns.keys().collect();
    names.sort();
    names
        .into_iter()
        .map(|name| {
            let stats = &container.columns[name];
            let min = stats.min_value.as_ref().map(|a| {
                arrow_cast::display::array_value_to_string(a.as_ref(), 0).unwrap_or_default()
            });
            let max = stats.max_value.as_ref().map(|a| {
                arrow_cast::display::array_value_to_string(a.as_ref(), 0).unwrap_or_default()
            });
            (
                file.to_string(),
                name.clone(),
                format!("{}", stats.data_type),
                min,
                max,
                num_rows,
            )
        })
        .collect()
}

/// `hudi_stats(uri)`: one row per (data file, column) with the file-level
/// min/max from the parquet footer, exactly the statistics the kernel's file
/// pruner consults. Files without a parquet base (log-only slices, HFile/Lance
/// base files) are skipped.
pub fn stats_batches(opened: &OpenedTable) -> Result<Vec<RecordBatch>, String> {
    runtime().block_on(async {
        use hudi::storage::Storage;
        use parquet::arrow::async_reader::ParquetObjectReader;
        use parquet::file::metadata::ParquetMetaDataReader;

        let table = &opened.table;
        let schema = table
            .get_schema()
            .await
            .map_err(|e| format!("failed to resolve schema: {e}"))?;
        let slices = table
            .get_file_slices(&ReadOptions::new())
            .await
            .map_err(|e| format!("failed to list file slices: {e}"))?;

        let mut rows: Vec<StatsRow> = Vec::new();
        for fs in &slices {
            let Some(base) = fs.base_file.as_ref() else {
                continue;
            };
            if !base.extension.eq_ignore_ascii_case("parquet") {
                continue;
            }
            let rel = fs
                .base_file_relative_path()
                .map_err(|e| format!("no base file path: {e}"))?;
            let Some(rel) = rel else {
                continue;
            };

            // Read only the parquet footer, the same way the file pruner reads
            // it, instead of the whole file: a stats query (or a DESCRIBE of
            // hudi_stats) otherwise pays the size of every base file on the
            // critical path before it can return its rows. A file with no
            // resolvable size, or a table with no buildable object store, falls
            // back to a whole-file read.
            let meta: Arc<ParquetMetaData> = match &opened.footer_store {
                Some(store) if base.file_metadata.as_ref().map_or(false, |m| m.size > 0) => {
                    let size = base.file_metadata.as_ref().unwrap().size;
                    let url = join_url_segments(&table.base_url(), &[rel.as_str()])
                        .map_err(|e| format!("no base file url: {e}"))?;
                    let path = ObjectPath::from_url_path(url.path())
                        .ok()
                        .ok_or_else(|| format!("no object path for {rel}"))?;
                    let mut reader = ParquetObjectReader::new(Arc::clone(store), path)
                        .with_file_size(size)
                        .with_footer_size_hint(FOOTER_READ_SIZE);
                    reader
                        .get_metadata(None)
                        .await
                        .map_err(|e| format!("failed to read parquet footer {rel}: {e}"))
                }
                _ => {
                    // No object-store footer reader for this table (e.g. the
                    // store could not be built here): fall back to reading the
                    // file through hudi-rs's storage.
                    let storage = Storage::new(
                        Arc::new(table.storage_options()),
                        Arc::clone(&table.hudi_configs),
                    )
                    .map_err(|e| format!("failed to open storage: {e}"))?;
                    let bytes = storage
                        .get_file_data(&rel)
                        .await
                        .map_err(|e| format!("failed to read {rel}: {e}"))?;
                    let mut src = FooterSource { bytes };
                    let meta = ParquetMetaDataReader::new()
                        .load_via_suffix_and_finish(&mut src)
                        .await
                        .map_err(|e| format!("failed to read parquet footer {rel}: {e}"))?;
                    Ok(Arc::new(meta))
                }
            }?;
            let container =
                hudi::statistics::StatisticsContainer::from_parquet_metadata(&meta, &schema);
            rows.extend(footer_stats_rows(&rel, &container));
        }

        use arrow::array::{Int64Array, StringArray};
        let schema = Arc::new(stats_schema());
        let cols: Vec<arrow::array::ArrayRef> = vec![
            Arc::new(StringArray::from(
                rows.iter().map(|r| r.0.as_str()).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter().map(|r| r.1.as_str()).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter().map(|r| r.2.as_str()).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter().map(|r| r.3.as_deref()).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter().map(|r| r.4.as_deref()).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                rows.iter().map(|r| r.5).collect::<Vec<_>>(),
            )),
        ];
        RecordBatch::try_new(schema, cols)
            .map(|b| vec![b])
            .map_err(|e| format!("failed to build hudi_stats batch: {e}"))
    })
}

/// The result schema of a metadata function: a zero-row batch. Used by the
/// C++ bind to learn the columns without reading any of the function's data
/// (e.g. a `DESCRIBE` must not pay the cost of reading every base file's
/// footer). For `kind == 0` (hudi_mdt) an error is returned when the table has
/// no metadata table, so the function fails the way it always did at bind.
pub fn metadata_schema(table: &Table, kind: i32) -> Result<Schema, String> {
    match kind {
        0 if !table.is_metadata_table_enabled() => Err(
            "hudi_mdt: table has no metadata table enabled (hoodie.metadata.enable=false or absent)"
                .into(),
        ),
        0 => Ok(mdt_schema()),
        1 => Ok(commits_schema()),
        2 => Ok(stats_schema()),
        other => Err(format!("unknown metadata kind {other}")),
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use arrow::array::{
        Array, Decimal128Array, Float64Array, Int32Array, Int64Array, StringArray, StringViewArray,
    };
    use futures::StreamExt;

    /// An in-repo fixture's absolute path; the kernel rejects a `..` segment.
    pub(crate) fn fixture(name: &str) -> String {
        std::fs::canonicalize(format!(
            "{}/../test/fixture/{name}",
            env!("CARGO_MANIFEST_DIR")
        ))
        .expect("fixture path")
        .to_string_lossy()
        .into_owned()
    }

    fn total_rows(batches: &[RecordBatch]) -> u64 {
        batches.iter().map(|b| b.num_rows() as u64).sum()
    }

    #[test]
    fn alter_rejects_stale_snapshots_and_invalidates_planned_writes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("records");
        let target = path.to_str().unwrap();
        let row = RecordBatch::try_from_iter(vec![(
            "id",
            Arc::new(Int64Array::from(vec![1])) as arrow::array::ArrayRef,
        )])
        .unwrap();
        create_table(target, &[], "id", false, &row.schema(), None).unwrap();
        let snapshot = || table_snapshot_id(&open_table(target, None, None).unwrap().table);
        let initial = snapshot();
        let add = |name: &str, expected: &str| {
            let column = Schema::new(vec![Field::new(name, DataType::Utf8, true)]);
            alter::add_column(target, &[], &column, expected)
        };
        add("source", &initial).unwrap();
        let committed = snapshot();
        assert_ne!(initial, committed);
        for invalid in [&initial[..], "unknown"] {
            assert!(add("other", invalid)
                .unwrap_err()
                .contains("snapshot changed"));
        }
        assert!(write_table(target, &[], row, 1, Some(initial), false)
            .unwrap_err()
            .contains("snapshot changed"));
        assert_eq!(snapshot(), committed);
    }

    #[test]
    fn mixed_merge_rejects_a_stale_or_missing_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("records");
        let target = path.to_str().unwrap();
        let row = RecordBatch::try_from_iter(vec![(
            "id",
            Arc::new(Int64Array::from(vec![1])) as arrow::array::ArrayRef,
        )])
        .unwrap();
        create_table(target, &[], "id", false, &row.schema(), Some(row.clone())).unwrap();
        let snapshot = || table_snapshot_id(&open_table(target, None, None).unwrap().table);
        let current = snapshot();
        for expected in [None, Some("unknown".into()), Some("no_commit".into())] {
            let error = write_table(target, &[], row.clone(), 5, expected, false).unwrap_err();
            assert!(error.contains("snapshot"), "{error}");
            assert_eq!(snapshot(), current);
        }
    }

    #[test]
    fn first_merge_rechecks_the_uncommitted_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("records");
        let target = path.to_str().unwrap();
        let row = RecordBatch::try_from_iter(vec![(
            "id",
            Arc::new(Int64Array::from(vec![1])) as arrow::array::ArrayRef,
        )])
        .unwrap();
        create_table(target, &[], "id", false, &row.schema(), None).unwrap();
        let snapshot = || table_snapshot_id(&open_table(target, None, None).unwrap().table);
        let initial = snapshot();
        assert_eq!(initial, "no_commit");
        let merge = |expected| {
            let batch = RecordBatch::try_from_iter(vec![
                (
                    "id",
                    Arc::new(Int64Array::from(vec![2])) as arrow::array::ArrayRef,
                ),
                ("marker", Arc::new(StringArray::from(vec![None::<&str>]))),
            ])
            .unwrap();
            write_table(target, &[], batch, 4, Some(expected), false)
        };
        assert!(merge("unknown".into())
            .unwrap_err()
            .contains("snapshot changed"));
        // Another writer commits a different key between planning and execution.
        write_table(target, &[], row, 0, None, false).unwrap();
        let committed = snapshot();
        assert_ne!(committed, initial);
        assert!(merge(initial).unwrap_err().contains("snapshot changed"));
        assert_eq!(snapshot(), committed);
        merge(committed.clone()).unwrap();
        assert_ne!(snapshot(), committed);
    }

    #[test]
    fn engine_io_is_distinct_from_the_kernel_pool() {
        // The engine's leaf reads and the kernel wrappers that await them
        // must not share blocking threads (C1-6): threads belong to one
        // runtime's pool, and thread ids are never reused, so disjointness
        // across many tasks shows the two runtimes are separate pools.
        let mut kernel_threads = std::collections::HashSet::new();
        let mut engine_threads = std::collections::HashSet::new();
        for _ in 0..16 {
            let k = runtime().spawn_blocking(|| std::thread::current().id());
            kernel_threads.insert(runtime().block_on(k).expect("kernel blocking task"));
            let e = engine_io().spawn_blocking(|| std::thread::current().id());
            engine_threads.insert(runtime().block_on(e).expect("engine blocking task"));
        }
        assert!(
            kernel_threads.is_disjoint(&engine_threads),
            "a thread ran work for both pools: kernel={kernel_threads:?} engine={engine_threads:?}"
        );
    }

    #[test]
    fn decimal_stats_value_renders_with_scale() {
        // `hudi_stats` renders min/max through arrow's display. Without the
        // `prettyprint` feature, Decimal128 arrays print the raw unscaled
        // i128 instead of the decimal (issue #27).
        let arr = Decimal128Array::from(vec![Some(2260_i128)])
            .with_precision_and_scale(15, 2)
            .unwrap();
        assert_eq!(
            arrow_cast::display::array_value_to_string(&arr, 0).unwrap(),
            "22.60" // 2260 unscaled at scale 2
        );
    }

    #[test]
    fn hudi_option_parsing_trims_and_pairs() {
        let args = HudiQueryArgs {
            hudi_options: Some(" a = 1 ;b=2; c=3 ".into()),
            ..Default::default()
        };
        let got = parse_hudi_option(&args).unwrap();
        assert_eq!(
            got,
            vec![
                ("a".into(), "1".into()),
                ("b".into(), "2".into()),
                ("c".into(), "3".into())
            ]
        );
    }

    #[test]
    fn hudi_option_none_is_empty() {
        assert!(parse_hudi_option(&HudiQueryArgs::default())
            .unwrap()
            .is_empty());
    }

    #[test]
    fn hudi_option_without_separator_is_an_error() {
        let args = HudiQueryArgs {
            hudi_options: Some("a=1; nope".into()),
            ..Default::default()
        };
        let err = parse_hudi_option(&args).unwrap_err();
        assert!(err.contains("nope"), "{err}");
    }

    #[test]
    fn query_type_selection() {
        let snapshot = read_options_for(&HudiQueryArgs::default()).unwrap();
        assert_eq!(snapshot.query_type().unwrap(), QueryType::Snapshot);
        let travel = read_options_for(&HudiQueryArgs {
            as_of: Some("x".into()),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(travel.as_of_timestamp(), Some("x"));
        let window = read_options_for(&HudiQueryArgs {
            start: Some("a".into()),
            end: Some("b".into()),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(window.query_type().unwrap(), QueryType::Incremental);
        assert_eq!(window.start_timestamp(), Some("a"));
        assert_eq!(window.end_timestamp(), Some("b"));
        let open_ended = read_options_for(&HudiQueryArgs {
            start: Some("a".into()),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(open_ended.query_type().unwrap(), QueryType::Incremental);
    }

    #[test]
    fn filter_spec_maps_every_operator() {
        for op in ["=", "!=", "<", "<=", ">", ">=", "IN", "NOT IN"] {
            let spec = FilterSpec {
                column: "c".into(),
                op: op.into(),
                values: vec!["1".into(), "2".into()],
            };
            let multi = op == "IN" || op == "NOT IN";
            let single = FilterSpec {
                values: vec!["1".into()],
                ..spec.clone()
            };
            assert!(single.to_kernel().is_ok(), "{op}");
            assert_eq!(spec.to_kernel().is_ok(), multi, "{op} with two values");
        }
        let bad = FilterSpec {
            column: "c".into(),
            op: "LIKE".into(),
            values: vec!["x".into()],
        };
        assert!(bad.to_kernel().is_err());
    }

    #[test]
    fn align_batch_reorders_and_casts_by_name() {
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("a", DataType::Int32, false),
                Field::new("b", DataType::Float64, false),
            ])),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(Float64Array::from(vec![0.5, 1.5])),
            ],
        )
        .unwrap();
        let target = Arc::new(Schema::new(vec![
            Field::new("b", DataType::Float64, true),
            Field::new("a", DataType::Int64, true),
        ]));
        let aligned = align_batch(&batch, &target).unwrap();
        assert_eq!(aligned.schema(), target);
        let a = aligned
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(a.values(), &[1, 2]);
    }

    #[test]
    fn align_batch_keeps_string_encodings_only_when_asked() {
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8View, true)])),
            vec![Arc::new(StringViewArray::from(vec![Some("a"), None]))],
        )
        .unwrap();
        let target = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, true)]));
        let cast = align_batch(&batch, &target).unwrap();
        assert_eq!(cast.schema(), target);
        assert!(cast
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .is_some());
        let kept = align_batch_with(&batch, &target, true).unwrap();
        assert_eq!(kept.schema().field(0).data_type(), &DataType::Utf8View);
        assert!(Arc::ptr_eq(kept.column(0), batch.column(0)));
    }

    #[test]
    fn align_batch_rejects_a_missing_column() {
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, true)])),
            vec![Arc::new(Int32Array::from(vec![1]))],
        )
        .unwrap();
        let target = Arc::new(Schema::new(vec![Field::new("z", DataType::Int32, true)]));
        let err = align_batch(&batch, &target).unwrap_err();
        assert!(err.contains("\"z\""), "{err}");
    }

    /// Plans the in-repo COW fixture the way `read_hudi` does and streams its
    /// slices with a projection and a filter, checking the rows against the
    /// kernel's own `Table::read`.
    #[test]
    fn planned_scan_streams_projected_filtered_batches() {
        let p = fixture("cow_v6_nonpartitioned");
        let opened = open_table(&p, None, None).expect("open");
        let schema = read_schema(&opened.table).expect("schema");
        assert!(schema.field_with_name("_hoodie_commit_time").is_ok());

        let plan = plan_scan(&opened, &HudiQueryArgs::default(), Vec::new()).expect("plan");
        assert_eq!(plan.slices.len(), 1);
        assert_eq!(plan.partition_count(), 1);
        // The kernel estimates a file's rows from its size, so only presence is checked.
        assert!(plan.row_estimate().is_some());

        let filtered = plan_scan(
            &opened,
            &HudiQueryArgs::default(),
            vec![FilterSpec {
                column: "intField".into(),
                op: ">".into(),
                values: vec!["20000".into()],
            }],
        )
        .expect("plan");
        let columns = vec!["intField".to_string(), "id".to_string()];
        let projected = Arc::new(Schema::new(vec![
            schema.field_with_name("intField").unwrap().clone(),
            schema.field_with_name("id").unwrap().clone(),
        ]));
        let options = slice_read_options(&filtered, &columns, 2).expect("options");
        let mut rows = 0;
        let mut sum = 0i64;
        for slice in &filtered.slices {
            let mut stream = runtime()
                .block_on(open_slice_stream(&filtered, slice, &options))
                .expect("stream");
            while let Some(batch) = runtime().block_on(stream.next()) {
                let batch = align_batch(&batch.expect("batch"), &projected).expect("align");
                assert!(batch.num_rows() <= 2, "batch of {} rows", batch.num_rows());
                let ints = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                sum += ints.iter().flatten().map(i64::from).sum::<i64>();
                rows += batch.num_rows();
            }
        }
        let reference = hudi_read_batches(&p, &HudiQueryArgs::default()).expect("read");
        assert_eq!(total_rows(&reference), 4);
        assert_eq!(rows, 3, "one of the four rows has intField <= 20000");
        assert_eq!(sum, 120_000 - 15_000);
    }

    /// hudi-rs leaves a base file's `num_records` at 0 when it could not
    /// estimate it, so such a scan has no estimate rather than 0 rows.
    #[test]
    fn row_estimate_is_unknown_when_a_base_file_has_no_count() {
        let p = fixture("cow_v6_simplekeygen_nonhivestyle");
        let opened = open_table(&p, None, None).expect("open");
        let mut plan = plan_scan(&opened, &HudiQueryArgs::default(), Vec::new()).expect("plan");
        assert!(plan.slices.len() > 1);
        assert!(plan.row_estimate().expect("every base file has a count") > 0);

        let metadata = plan.slices[0]
            .base_file
            .as_mut()
            .and_then(|base| base.file_metadata.as_mut())
            .expect("base file metadata");
        assert!(metadata.size > 0);
        metadata.num_records = 0;
        assert_eq!(plan.row_estimate(), None);

        // A plan that keeps no slice reads no rows.
        plan.slices.clear();
        assert_eq!(plan.row_estimate(), Some(0));
    }

    /// Reads every slice of `opened` through the planned scan, sorted by record key.
    fn planned_rows(opened: &OpenedTable) -> Vec<String> {
        let plan = plan_scan(opened, &HudiQueryArgs::default(), Vec::new()).expect("plan");
        let columns = vec!["_hoodie_record_key".to_string()];
        let options = slice_read_options(&plan, &columns, 1024).expect("options");
        let mut keys = Vec::new();
        for slice in &plan.slices {
            let mut stream = runtime()
                .block_on(open_slice_stream(&plan, slice, &options))
                .expect("stream");
            while let Some(batch) = runtime().block_on(stream.next()) {
                let batch = batch.expect("batch");
                let column = arrow_cast::cast(batch.column(0), &DataType::Utf8).unwrap();
                let column = column.as_any().downcast_ref::<StringArray>().unwrap();
                keys.extend(column.iter().flatten().map(str::to_string));
            }
        }
        keys.sort();
        keys
    }

    /// A table opened with the engine's file I/O reads every file through it,
    /// the metadata table's included, and returns the rows a plain open does.
    #[test]
    #[cfg_attr(
        windows,
        ignore = "a local table routed through the engine maps to POSIX paths only; the routed remote schemes are unaffected"
    )]
    fn engine_file_io_serves_the_reads_of_a_table_with_a_metadata_table() {
        use crate::duckdb_io::tests::{mock_file_io, MockIo};
        use std::sync::atomic::{AtomicUsize, Ordering};

        let path = fixture("mor_v9_mdt_simple/v9_txns_simple_meta");
        let expected = planned_rows(&open_table(&path, None, None).expect("open"));
        assert!(!expected.is_empty());

        let released = Arc::new(AtomicUsize::new(0));
        let (io, mock) = mock_file_io(MockIo {
            released: Arc::clone(&released),
            ..Default::default()
        });
        let io = unsafe { FileIo::take(&io) }.unwrap();
        let opened = open_table(&path, None, Some(io)).expect("open with engine I/O");
        assert!(opened.engine_io);
        assert!(opened.table.is_metadata_table_enabled());
        assert_eq!(planned_rows(&opened), expected);

        let uris = unsafe { &*mock }.uris.lock().unwrap().clone();
        let served = |needle: &str| uris.iter().any(|u| u.contains(needle));
        assert!(served(".hoodie/hoodie.properties"), "{uris:?}");
        assert!(
            served(".hoodie/metadata/"),
            "metadata table reads: {uris:?}"
        );
        assert!(
            uris.iter()
                .any(|u| !u.contains("/.hoodie/") && u.ends_with(".parquet")),
            "base file reads: {uris:?}"
        );
        // hudi-rs looks for `hudi-defaults.conf` through the table's store too.
        assert!(
            uris.iter()
                .all(|u| u.starts_with(&format!("{path}/")) || u.ends_with("/hudi-defaults.conf")),
            "{uris:?}"
        );

        drop(opened);
        assert_eq!(
            released.load(Ordering::SeqCst),
            1,
            "dropping the table releases the I/O"
        );
    }

    #[test]
    #[cfg_attr(
        windows,
        ignore = "a local table routed through the engine maps to POSIX paths only; the routed remote schemes are unaffected"
    )]
    fn a_plan_offers_its_base_files_at_the_paths_and_sizes_the_store_reads() {
        use crate::duckdb_io::tests::{mock_file_io, MockIo};

        let mut offered = Vec::new();
        for name in [
            "mor_v9_mdt_simple/v9_txns_simple_meta",
            "mor_v6_simplekeygen_nonhivestyle",
        ] {
            let (io, mock) = mock_file_io(MockIo::default());
            let io = unsafe { FileIo::take(&io) }.unwrap();
            let opened = open_table(&fixture(name), None, Some(io)).expect("open with engine I/O");
            let plan = plan_scan(&opened, &HudiQueryArgs::default(), Vec::new()).expect("plan");
            let planned = planned_base_file_sizes(&opened.table, &plan.slices);
            planned_rows(&opened);

            let uris = unsafe { &*mock }.uris.lock().unwrap().clone();
            for (location, size) in planned {
                let uri = format!("/{location}");
                assert!(uris.contains(&uri), "{uri} not among {uris:?}");
                assert_eq!(std::fs::metadata(&uri).unwrap().len(), size, "{uri}");
                offered.push(uri);
            }
        }
        // Base files found through the metadata table and through a listing,
        // and no log file.
        assert!(offered
            .iter()
            .any(|u| u.contains("v9_txns_simple_meta") && u.ends_with(".parquet")));
        assert!(offered
            .iter()
            .any(|u| u.contains("mor_v6") && u.ends_with(".parquet")));
        assert!(offered.iter().all(|u| !u.contains(".log.")), "{offered:?}");
    }

    /// A table the engine is not authorized to read is opened again with
    /// hudi-rs's own I/O, while any other engine failure, or a file the engine
    /// reports missing, fails the open.
    #[test]
    #[cfg_attr(
        windows,
        ignore = "a local table routed through the engine maps to POSIX paths only; the routed remote schemes are unaffected"
    )]
    fn an_engine_access_denial_reopens_the_table_with_hudi_rs_io() {
        use crate::duckdb_io::tests::{mock_file_io, MockIo};
        use std::sync::atomic::{AtomicUsize, Ordering};

        let open_through = |mock: MockIo, path: &str| {
            let (io, _) = mock_file_io(mock);
            let io = unsafe { FileIo::take(&io) }.unwrap();
            open_table(path, None, Some(io))
        };
        let path = fixture("cow_v6_nonpartitioned");
        let properties = format!("{path}/.hoodie/hoodie.properties");
        let expected = planned_rows(&open_table(&path, None, None).expect("open"));

        let released = Arc::new(AtomicUsize::new(0));
        let mut mock = MockIo {
            released: Arc::clone(&released),
            ..Default::default()
        };
        mock.denied
            .insert(properties.clone(), "HTTP 403 Forbidden".into());
        let opened = open_through(mock, &path).expect("open with hudi-rs I/O");
        assert!(!opened.engine_io);
        assert_eq!(
            released.load(Ordering::SeqCst),
            1,
            "the engine's I/O is released once the open gives it up"
        );
        assert_eq!(planned_rows(&opened), expected);

        let mut mock = MockIo::default();
        mock.errors
            .insert(properties.clone(), "HTTP 503 Service Unavailable".into());
        let Err(error) = open_through(mock, &path) else {
            panic!("an engine failure other than a denial must fail the open");
        };
        assert!(error.contains("HTTP 503 Service Unavailable"), "{error}");
        assert!(!error.contains("hudi-rs's own I/O"), "{error}");

        let mock = MockIo {
            missing: vec![properties],
            ..Default::default()
        };
        let Err(error) = open_through(mock, &path) else {
            panic!("a missing hoodie.properties must fail the open");
        };
        assert!(error.contains("hoodie.properties not found"), "{error}");
        assert!(!error.contains("hudi-rs's own I/O"), "{error}");
    }

    /// When the open with hudi-rs's own I/O fails too, the error reports the
    /// engine's failure first and then hudi-rs's.
    #[test]
    #[cfg_attr(
        windows,
        ignore = "a local table routed through the engine maps to POSIX paths only; the routed remote schemes are unaffected"
    )]
    fn a_failed_reopen_reports_both_errors() {
        use crate::duckdb_io::tests::{mock_file_io, MockIo};

        let path = format!("{}/no_such_table", fixture(""));
        let mut mock = MockIo::default();
        mock.denied.insert(
            format!("{path}/.hoodie/hoodie.properties"),
            "HTTP 403 Forbidden".into(),
        );
        let (io, _) = mock_file_io(mock);
        let io = unsafe { FileIo::take(&io) }.unwrap();
        let Err(error) = open_table(&path, None, Some(io)) else {
            panic!("a table neither I/O can read must fail the open");
        };
        let engine = error.find("HTTP 403 Forbidden").expect(&error);
        let reopen = error
            .find("opening it again with hudi-rs's own I/O also failed")
            .expect(&error);
        let kernel = error.find("hoodie.properties not found").expect(&error);
        assert!(engine < reopen && reopen < kernel, "{error}");
    }

    #[test]
    fn remote_tables_with_equal_options_share_one_store() {
        let opts = |region: &str| vec![("aws_region".to_string(), region.to_string())];
        let store = |uri: &str, region: &str| {
            remote_object_store(uri, &opts(region))
                .unwrap()
                .expect("a remote store")
        };
        let first = store("s3://share-test-a/t1", "us-east-1");
        assert!(Arc::ptr_eq(
            &first,
            &store("s3://share-test-a/other/t2", "us-east-1")
        ));
        assert!(!Arc::ptr_eq(
            &first,
            &store("s3://share-test-b/t1", "us-east-1")
        ));
        assert!(!Arc::ptr_eq(
            &first,
            &store("s3://share-test-a/t1", "us-west-2")
        ));
        assert!(!Arc::ptr_eq(
            &store("gs://share-test-gcs/t1", "us-east-1"),
            &store("gs://share-test-gcs/t1", "us-east-1")
        ));
        assert!(remote_object_store(&fixture("cow_v6_nonpartitioned"), &[])
            .unwrap()
            .is_none());
    }

    #[test]
    fn shared_stores_start_over_past_the_cap() {
        use hudi::object_store::memory::InMemory;

        let key = |i: usize| (format!("s3://bucket-{i}"), Vec::new());
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let mut stores = SharedStores::new();
        for i in 0..MAX_SHARED_STORES {
            insert_bounded(&mut stores, key(i), store.clone());
        }
        insert_bounded(&mut stores, key(0), store.clone());
        assert_eq!(stores.len(), MAX_SHARED_STORES);
        insert_bounded(&mut stores, key(MAX_SHARED_STORES), store);
        assert_eq!(stores.len(), 1);
        assert!(stores.contains_key(&key(MAX_SHARED_STORES)));
    }

    /// A remote table opened without engine I/O reads through the process's
    /// store for its root and options: the fixture is served from a local
    /// directory at an `s3://` URI, which a store built for it could not reach.
    #[test]
    fn remote_open_reads_through_the_shared_store() {
        use hudi::object_store::local::LocalFileSystem;

        let dir = fixture("cow_v6_nonpartitioned");
        let parent = std::path::Path::new(&dir).parent().unwrap();
        let uri = "s3://shared-store-test/cow_v6_nonpartitioned";
        let open_opts = vec![("shared.store.test".to_string(), "1".to_string())];
        let mut options: Vec<(String, String)> =
            fallback_storage_options(&open_opts, std::env::vars())
                .into_iter()
                .collect();
        options.sort();
        let key = ("s3://shared-store-test".to_string(), options);
        SHARED_STORES
            .get_or_init(|| Mutex::new(HashMap::new()))
            .lock()
            .unwrap()
            .insert(
                key.clone(),
                Arc::new(LocalFileSystem::new_with_prefix(parent).unwrap()),
            );

        let args = HudiQueryArgs {
            hudi_options: Some("shared.store.test=1".to_string()),
            ..Default::default()
        };
        let shared = hudi_read_batches(uri, &args);
        SHARED_STORES.get().unwrap().lock().unwrap().remove(&key);
        let shared = shared.expect("read through the shared store");
        let local = hudi_read_batches(&dir, &HudiQueryArgs::default()).expect("local read");
        assert!(total_rows(&local) > 0);
        assert_eq!(total_rows(&shared), total_rows(&local));
    }

    #[tokio::test]
    async fn s3_listing_with_metadata_disabled_fails_before_network() {
        let store = build_object_store(
            &Url::parse("s3a://bucket/table").unwrap(),
            [
                ("aws_ec2_metadata_disabled".into(), "true".into()),
                ("aws_metadata_endpoint".into(), "http://127.0.0.1:9".into()),
            ],
        )
        .unwrap();
        let error = store.list_with_delimiter(None).await.err().unwrap();
        assert!(error.to_string().contains("IMDS) is disabled"), "{error}");
    }

    #[test]
    fn fallback_storage_options_resolve_like_the_table_builder() {
        let open_opts = vec![
            ("hoodie.read.as.of.timestamp".to_string(), "1".to_string()),
            ("aws_region".to_string(), "us-east-1".to_string()),
        ];
        let env = vec![
            ("AWS_REGION".to_string(), "eu-west-1".to_string()),
            ("AWS_ENDPOINT".to_string(), "http://localhost".to_string()),
            ("AWS_EC2_METADATA_DISABLED".to_string(), "true".to_string()),
            (
                "HOODIE_ENV_fs_DOT_s3a_DOT_endpoint".to_string(),
                "x".to_string(),
            ),
            ("HOME".to_string(), "/home".to_string()),
        ];
        let options = fallback_storage_options(&open_opts, env);
        assert_eq!(
            options.get("aws_region").map(String::as_str),
            Some("us-east-1")
        );
        assert_eq!(
            options.get("aws_endpoint").map(String::as_str),
            Some("http://localhost")
        );
        assert_eq!(
            options.get("aws_ec2_metadata_disabled").map(String::as_str),
            Some("true")
        );
        assert_eq!(
            options.get("fs.s3a.endpoint").map(String::as_str),
            Some("x")
        );
        assert!(!options.contains_key("hoodie.read.as.of.timestamp"));
        assert!(!options.contains_key("home"));
    }

    fn secret(fields: &[(&str, &str)]) -> Vec<(String, String)> {
        fields
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    fn with_secret(env: &[(&str, &str)], fields: &[(&str, &str)]) -> HashMap<String, String> {
        let env = env.iter().map(|(k, v)| (k.to_string(), v.to_string()));
        let mut options = fallback_storage_options(&[], env);
        apply_s3_secret(&mut options, "bucket", &secret(fields));
        options
    }

    fn option<'a>(options: &'a HashMap<String, String>, key: &str) -> Option<&'a str> {
        options.get(key).map(String::as_str)
    }

    #[test]
    fn an_s3_secret_replaces_the_environment_credentials() {
        // A credential_chain secret: resolved keys, a session token, the
        // profile's region and the AWS endpoint httpfs records for it.
        let env = [
            ("AWS_ACCESS_KEY_ID", "env-key"),
            ("AWS_SECRET_ACCESS_KEY", "env-secret"),
            ("AWS_SESSION_TOKEN", "env-token"),
            ("AWS_REGION", "us-east-1"),
        ];
        let options = with_secret(
            &env,
            &[
                ("key_id", "key0"),
                ("secret", "secret0"),
                ("session_token", "token0"),
                ("region", "eu-west-1"),
                ("endpoint", "s3.amazonaws.com"),
                ("url_style", "vhost"),
                ("use_ssl", "true"),
            ],
        );
        assert_eq!(option(&options, "aws_access_key_id"), Some("key0"));
        assert_eq!(option(&options, "aws_secret_access_key"), Some("secret0"));
        assert_eq!(option(&options, "aws_session_token"), Some("token0"));
        assert_eq!(option(&options, "aws_region"), Some("eu-west-1"));
        assert_eq!(option(&options, "aws_endpoint"), None);
        assert_eq!(option(&options, "aws_virtual_hosted_style_request"), None);
        assert_eq!(option(&options, "aws_skip_signature"), None);

        // Explicit keys with no token: the environment's token is not mixed in,
        // and the environment's region stays when the secret has none.
        let options = with_secret(
            &env,
            &[
                ("key_id", "key0"),
                ("secret", "secret0"),
                ("session_token", ""),
                ("region", ""),
            ],
        );
        assert_eq!(option(&options, "aws_access_key_id"), Some("key0"));
        assert_eq!(option(&options, "aws_session_token"), None);
        assert_eq!(option(&options, "aws_region"), Some("us-east-1"));

        // No keys, or only one of the two: listing goes unsigned.
        let options = with_secret(&env, &[("key_id", "key0"), ("secret", " ")]);
        assert_eq!(option(&options, "aws_skip_signature"), Some("true"));
        assert_eq!(option(&options, "aws_access_key_id"), None);
        assert_eq!(option(&options, "aws_secret_access_key"), None);
        assert_eq!(option(&options, "aws_session_token"), None);
    }

    #[test]
    fn an_s3_secret_drops_the_environment_endpoints() {
        let env = [
            ("AWS_ENDPOINT", "https://elsewhere"),
            ("AWS_ENDPOINT_URL", "https://elsewhere"),
            ("AWS_ENDPOINT_URL_S3", "https://elsewhere"),
        ];
        let secret = [
            ("key_id", "key0"),
            ("secret", "secret0"),
            ("region", "us-west-2"),
        ];
        let options = with_secret(&env, &secret);
        for key in ["aws_endpoint", "aws_endpoint_url", "aws_endpoint_url_s3"] {
            assert_eq!(option(&options, key), None, "{key}");
        }
        let options = with_secret(
            &env,
            &[("endpoint", "localhost:9000"), ("use_ssl", "false")],
        );
        assert_eq!(
            option(&options, "aws_endpoint"),
            Some("http://localhost:9000")
        );
        assert_eq!(option(&options, "aws_endpoint_url"), None);
        assert_eq!(option(&options, "aws_endpoint_url_s3"), None);
    }

    #[test]
    fn an_s3_secret_endpoint_keeps_its_scheme_and_url_style() {
        // MinIO: path style over plain HTTP.
        let options = with_secret(
            &[("AWS_ENDPOINT", "https://elsewhere")],
            &[
                ("key_id", "key0"),
                ("secret", "secret0"),
                ("endpoint", "localhost:9000"),
                ("url_style", "path"),
                ("use_ssl", "false"),
            ],
        );
        assert_eq!(
            option(&options, "aws_endpoint"),
            Some("http://localhost:9000")
        );
        assert_eq!(
            option(&options, "aws_virtual_hosted_style_request"),
            Some("false")
        );
        assert_eq!(option(&options, "aws_allow_http"), Some("true"));

        // Virtual-hosted style on a custom endpoint addresses the bucket's host.
        let options = with_secret(
            &[],
            &[
                ("key_id", "key0"),
                ("secret", "secret0"),
                ("region", "auto"),
                ("endpoint", "account0.r2.cloudflarestorage.com/"),
                ("url_style", "vhost"),
                ("use_ssl", "true"),
            ],
        );
        assert_eq!(
            option(&options, "aws_endpoint"),
            Some("https://bucket.account0.r2.cloudflarestorage.com")
        );
        assert_eq!(
            option(&options, "aws_virtual_hosted_style_request"),
            Some("true")
        );
        assert_eq!(option(&options, "aws_allow_http"), None);
        assert_eq!(option(&options, "aws_region"), Some("auto"));

        // An endpoint given with its scheme keeps it, whatever use_ssl says.
        let options = with_secret(
            &[],
            &[
                ("key_id", "k"),
                ("secret", "s"),
                ("endpoint", "http://minio:9000"),
                ("use_ssl", "true"),
            ],
        );
        assert_eq!(option(&options, "aws_endpoint"), Some("http://minio:9000"));
        assert_eq!(option(&options, "aws_allow_http"), Some("true"));
        assert_eq!(
            option(&options, "aws_virtual_hosted_style_request"),
            Some("false")
        );
    }

    #[test]
    fn aws_endpoints_are_left_to_the_region() {
        for endpoint in [
            "s3.amazonaws.com",
            "s3.eu-west-1.amazonaws.com",
            "https://s3.us-west-2.amazonaws.com/",
            "s3.dualstack.us-east-1.amazonaws.com:443",
        ] {
            assert!(is_aws_endpoint(endpoint), "{endpoint}");
        }
        for endpoint in [
            "localhost:9000",
            "account0.r2.cloudflarestorage.com",
            "storage.googleapis.com",
            "s3.example.com",
        ] {
            assert!(!is_aws_endpoint(endpoint), "{endpoint}");
        }
    }

    /// Answers one request on a local port with an S3 listing of one file and
    /// one directory, and returns the port and the request it got.
    fn one_request_s3() -> (u16, std::thread::JoinHandle<String>) {
        use std::io::{Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = Vec::new();
            let mut buf = [0u8; 4096];
            while !request.windows(4).any(|w| w == b"\r\n\r\n") {
                let n = stream.read(&mut buf).unwrap();
                if n == 0 {
                    break;
                }
                request.extend_from_slice(&buf[..n]);
            }
            let body = concat!(
                r#"<?xml version="1.0" encoding="UTF-8"?>"#,
                r#"<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">"#,
                "<Name>bucket</Name><Prefix>table/.hoodie/</Prefix><KeyCount>2</KeyCount>",
                "<MaxKeys>1000</MaxKeys><Delimiter>/</Delimiter><IsTruncated>false</IsTruncated>",
                "<Contents><Key>table/.hoodie/hoodie.properties</Key>",
                "<LastModified>2026-12-01T00:00:00.000Z</LastModified>",
                r#"<ETag>"tag0"</ETag><Size>10</Size><StorageClass>STANDARD</StorageClass></Contents>"#,
                "<CommonPrefixes><Prefix>table/.hoodie/timeline/</Prefix></CommonPrefixes>",
                "</ListBucketResult>"
            );
            write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .unwrap();
            String::from_utf8_lossy(&request).into_owned()
        });
        (port, server)
    }

    /// Lists `table/.hoodie/` of `s3://bucket/table` through the store an
    /// engine-read table gets with `fields` as its secret.
    fn list_with_secret(fields: &[(&str, &str)]) -> hudi::object_store::ListResult {
        let (io, _) = crate::duckdb_io::tests::mock_file_io(Default::default());
        let io = unsafe { FileIo::take(&io) }
            .unwrap()
            .with_secret(secret(fields));
        let store = engine_object_store("s3://bucket/table", &[], io).unwrap();
        runtime()
            .block_on(store.list_with_delimiter(Some(&ObjectPath::from("table/.hoodie"))))
            .unwrap()
    }

    #[test]
    fn an_engine_read_s3_table_lists_with_its_secret() {
        let (port, server) = one_request_s3();
        let endpoint = format!("127.0.0.1:{port}");
        let listed = list_with_secret(&[
            ("key_id", "AKIDLISTINGTEST"),
            ("secret", "secret0"),
            ("session_token", "token0"),
            ("region", "eu-west-1"),
            ("endpoint", &endpoint),
            ("url_style", "path"),
            ("use_ssl", "false"),
        ]);
        let request = server.join().unwrap();
        let request_line = request.lines().next().unwrap_or_default();
        assert!(
            request_line.starts_with("GET /bucket?") && request_line.contains("delimiter=%2F"),
            "{request_line}"
        );
        let request = request.to_ascii_lowercase();
        assert!(
            request.contains("credential=akidlistingtest/")
                && request.contains("/eu-west-1/s3/aws4_request"),
            "the listing is not signed with the secret: {request}"
        );
        assert!(
            request.contains("x-amz-security-token: token0"),
            "{request}"
        );
        assert_eq!(listed.objects.len(), 1);
        assert_eq!(
            listed.objects[0].location.as_ref(),
            "table/.hoodie/hoodie.properties"
        );
        assert_eq!(listed.common_prefixes.len(), 1);
    }

    #[test]
    fn an_engine_read_s3_table_whose_secret_has_no_keys_lists_unsigned() {
        let (port, server) = one_request_s3();
        let endpoint = format!("http://127.0.0.1:{port}");
        list_with_secret(&[
            ("key_id", ""),
            ("secret", ""),
            ("region", "us-east-1"),
            ("endpoint", &endpoint),
        ]);
        let request = server.join().unwrap().to_ascii_lowercase();
        assert!(!request.contains("authorization:"), "{request}");
    }

    #[test]
    fn metadata_batches_for_the_fixtures() {
        let cow = open_table(&fixture("cow_v6_nonpartitioned"), None, None).expect("open");
        let (info, files) = table_metadata("x", &cow.table).expect("meta");
        assert!(info.contains("type=COPY_ON_WRITE"), "{info}");
        assert_eq!(files.len(), 1);
        let commits = commits_batches(&cow.table).expect("commits");
        assert_eq!(total_rows(&commits), 2);
        let stats = stats_batches(&cow).expect("stats");
        assert_eq!(total_rows(&stats), 16);
        assert!(mdt_batches(&cow.table)
            .unwrap_err()
            .contains("no metadata table"));

        let mdt = open_table(
            &fixture("mor_v9_mdt_simple/v9_txns_simple_meta"),
            None,
            None,
        )
        .expect("open");
        let files = mdt_batches(&mdt.table).expect("mdt");
        assert!(total_rows(&files) >= 17);
    }

    /// A scratch copy of the two-commit COW fixture, removed when dropped.
    pub(crate) struct ScratchTable {
        root: std::path::PathBuf,
        pub(crate) table: std::path::PathBuf,
    }

    impl ScratchTable {
        pub(crate) fn new(name: &str) -> Self {
            fn copy_dir(from: &std::path::Path, to: &std::path::Path) {
                std::fs::create_dir_all(to).expect("create dir");
                for entry in std::fs::read_dir(from).expect("read dir") {
                    let entry = entry.expect("dir entry");
                    let target = to.join(entry.file_name());
                    if entry.file_type().expect("file type").is_dir() {
                        copy_dir(&entry.path(), &target);
                    } else {
                        std::fs::copy(entry.path(), &target).expect("copy file");
                    }
                }
            }
            let root =
                std::env::temp_dir().join(format!("hudi-marker-{}-{name}", std::process::id()));
            let _ = std::fs::remove_dir_all(&root);
            // Built before the copy, so a failed copy is cleaned up too.
            let mut scratch = Self {
                table: root.join("table"),
                root,
            };
            copy_dir(
                std::path::Path::new(&fixture("cow_v6_nonpartitioned")),
                &scratch.table,
            );
            scratch.table = std::fs::canonicalize(&scratch.table).expect("table path");
            scratch
        }

        pub(crate) fn uri(&self) -> String {
            self.table.to_string_lossy().into_owned()
        }

        /// Moves a completed instant aside, as the table looks while that
        /// commit is inflight.
        fn hold(&self, instant: &str) {
            std::fs::rename(
                self.table.join(".hoodie").join(instant),
                self.root.join(instant),
            )
            .expect("hold instant");
        }

        fn complete(&self, instant: &str) {
            std::fs::rename(
                self.root.join(instant),
                self.table.join(".hoodie").join(instant),
            )
            .expect("complete instant");
        }
    }

    impl Drop for ScratchTable {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.root);
        }
    }

    const LATEST: &str = "20240418173551906.commit";
    const FIRST: &str = "20240418173550988.commit";

    #[test]
    fn timeline_marker_reports_a_commit_after_the_open() {
        let scratch = ScratchTable::new("after");
        scratch.hold(LATEST);
        let opened = open_table(&scratch.uri(), None, None).expect("open");
        let marker = TimelineMarker::new(&opened).expect("marker");
        assert_eq!(marker.dir, ".hoodie");
        assert!(marker.is_current(&opened.table).expect("check"));
        assert!(marker.is_current(&opened.table).expect("check"));

        scratch.complete(LATEST);
        assert!(!marker.is_current(&opened.table).expect("check"));
        assert!(!marker.is_current(&opened.table).expect("check"));

        let reopened = open_table(&scratch.uri(), None, None).expect("reopen");
        let marker = TimelineMarker::new(&reopened).expect("marker");
        assert!(marker.is_current(&reopened.table).expect("check"));
    }

    #[test]
    fn timeline_marker_reports_a_commit_before_its_first_check() {
        let scratch = ScratchTable::new("before");
        scratch.hold(LATEST);
        let opened = open_table(&scratch.uri(), None, None).expect("open");
        let marker = TimelineMarker::new(&opened).expect("marker");
        scratch.complete(LATEST);
        assert!(!marker.is_current(&opened.table).expect("check"));
    }

    #[test]
    fn timeline_marker_reports_an_instant_rewritten_in_place() {
        let scratch = ScratchTable::new("rewritten");
        let opened = open_table(&scratch.uri(), None, None).expect("open");
        let marker = TimelineMarker::new(&opened).expect("marker");
        assert!(marker.is_current(&opened.table).expect("check"));
        let instant = scratch.table.join(".hoodie").join(LATEST);
        let mut bytes = std::fs::read(&instant).expect("read instant");
        bytes.push(b'\n');
        std::fs::write(&instant, bytes).expect("rewrite instant");
        assert!(!marker.is_current(&opened.table).expect("check"));
    }

    #[test]
    fn timeline_marker_never_keeps_a_table_without_commits() {
        let scratch = ScratchTable::new("empty");
        scratch.hold(LATEST);
        scratch.hold(FIRST);
        let opened = open_table(&scratch.uri(), None, None).expect("open");
        assert!(opened.table.get_timeline().completed_commits.is_empty());
        let marker = TimelineMarker {
            dir: ".hoodie/no_such_dir".to_string(),
            ..TimelineMarker::new(&opened).expect("marker")
        };
        assert!(!marker.is_current(&opened.table).expect("check"));
        assert!(!marker.is_current(&opened.table).expect("check"));
    }

    #[test]
    fn timeline_marker_lists_through_the_store_the_table_was_opened_with() {
        let scratch = ScratchTable::new("store");
        scratch.hold(LATEST);
        let mut opened = open_table(&scratch.uri(), None, None).expect("open");
        opened.store = Some(Arc::new(object_store::local::LocalFileSystem::new()));
        let marker = TimelineMarker::new(&opened).expect("marker");
        assert!(matches!(marker.lister, TimelineLister::Store(..)));
        assert!(marker.is_current(&opened.table).expect("check"));

        let crc = scratch.table.join(".hoodie").join(format!(".{LATEST}.crc"));
        std::fs::write(crc, b"crc").expect("write checksum");
        assert!(marker.is_current(&opened.table).expect("check"));

        scratch.complete(LATEST);
        assert!(!marker.is_current(&opened.table).expect("check"));
    }

    #[test]
    fn timeline_marker_addresses_the_store_as_hudi_rs_does() {
        for (base, dir, expected) in [
            ("s3://bucket/warehouse/t", ".hoodie", "warehouse/t/.hoodie"),
            ("s3://bucket", ".hoodie", ".hoodie"),
            (
                "https://s3data.s3.us-east-1.amazonaws.com/warehouse/t",
                ".hoodie",
                "warehouse/t/.hoodie",
            ),
            (
                "gs://bucket/my%20t",
                ".hoodie/timeline",
                "my t/.hoodie/timeline",
            ),
            ("file:///tmp/a%25b/t", ".hoodie", "tmp/a%b/t/.hoodie"),
        ] {
            let url = Url::parse(base).unwrap();
            assert_eq!(store_path(&url, dir).unwrap().as_ref(), expected, "{base}");
        }
    }

    #[test]
    fn timeline_marker_lists_the_layout_two_timeline() {
        let opened = open_table(
            &fixture("mor_v9_mdt_simple/v9_txns_simple_meta"),
            None,
            None,
        )
        .expect("open");
        let marker = TimelineMarker::new(&opened).expect("marker");
        assert_eq!(marker.dir, ".hoodie/timeline");
        assert!(marker.is_current(&opened.table).expect("check"));
    }

    #[test]
    fn concurrent_plans_on_one_table_keep_their_own_slices() {
        let opened = Arc::new(
            open_table(&fixture("cow_v6_simplekeygen_nonhivestyle"), None, None).expect("open"),
        );
        let args = HudiQueryArgs::default();
        let filtered = vec![FilterSpec {
            column: "intField".into(),
            op: ">".into(),
            values: vec!["40000".into()],
        }];
        let all_slices = plan_scan(&opened, &args, Vec::new())
            .expect("plan")
            .slices
            .len();
        let kept_slices = plan_scan(&opened, &args, filtered.clone())
            .expect("plan")
            .slices
            .len();
        assert_eq!((all_slices, kept_slices), (3, 1));

        let threads: Vec<_> = (0..8)
            .map(|thread| {
                let opened = Arc::clone(&opened);
                let filtered = filtered.clone();
                std::thread::spawn(move || {
                    for _ in 0..50 {
                        let (filters, want) = if thread % 2 == 0 {
                            (Vec::new(), all_slices)
                        } else {
                            (filtered.clone(), kept_slices)
                        };
                        let plan =
                            plan_scan(&opened, &HudiQueryArgs::default(), filters).expect("plan");
                        assert_eq!(plan.slices.len(), want);
                    }
                })
            })
            .collect();
        for thread in threads {
            thread.join().expect("planning thread");
        }
    }

    /// The footer `ArrowWriter` writes for `batches` under `props`.
    fn footer_of(
        batches: &[RecordBatch],
        props: parquet::file::properties::WriterProperties,
    ) -> ParquetMetaData {
        let mut buf = Vec::new();
        let mut writer =
            parquet::arrow::ArrowWriter::try_new(&mut buf, batches[0].schema(), Some(props))
                .unwrap();
        for batch in batches {
            writer.write(batch).unwrap();
            writer.flush().unwrap();
        }
        writer.close().unwrap();
        parquet::file::metadata::ParquetMetaDataReader::new()
            .parse_and_finish(&bytes::Bytes::from(buf))
            .unwrap()
    }

    fn one_column(name: &str, array: arrow::array::ArrayRef) -> RecordBatch {
        RecordBatch::try_from_iter_with_nullable([(name, array, true)]).unwrap()
    }

    fn default_props() -> parquet::file::properties::WriterProperties {
        parquet::file::properties::WriterProperties::builder().build()
    }

    #[test]
    fn a_footer_range_spans_every_row_group_and_counts_their_nulls() {
        let footer = footer_of(
            &[
                one_column("k", Arc::new(Int64Array::from(vec![Some(5), Some(1)]))),
                one_column("k", Arc::new(Int64Array::from(vec![Some(9), None]))),
            ],
            default_props(),
        );
        assert_eq!(footer.num_row_groups(), 2);
        assert_eq!(
            footer_column_range(&footer, "k", &DataType::Int64),
            Some(ColumnRange {
                min: 1,
                max: 9,
                null_count: Some(1)
            })
        );
    }

    #[test]
    fn a_row_group_of_nulls_only_adds_no_bounds() {
        let footer = footer_of(
            &[
                one_column("k", Arc::new(Int32Array::from(vec![None, None]))),
                one_column("k", Arc::new(Int32Array::from(vec![Some(-3), Some(7)]))),
            ],
            default_props(),
        );
        assert_eq!(
            footer_column_range(&footer, "k", &DataType::Int32),
            Some(ColumnRange {
                min: -3,
                max: 7,
                null_count: Some(2)
            })
        );
        let nulls = footer_of(
            &[one_column(
                "k",
                Arc::new(Int32Array::from(vec![None, None])),
            )],
            default_props(),
        );
        assert_eq!(footer_column_range(&nulls, "k", &DataType::Int32), None);
    }

    #[test]
    fn a_corrupt_null_count_makes_the_range_unknown() {
        use parquet::file::metadata::{ColumnChunkMetaData, ParquetMetaData, RowGroupMetaData};
        use parquet::file::statistics::Statistics;
        let footer = footer_of(
            &[one_column(
                "k",
                Arc::new(Int64Array::from(vec![Some(5), None])),
            )],
            default_props(),
        );
        let schema_descr = footer.file_metadata().schema_descr().clone();
        // Corrupt the footer: the row group keeps its 2 rows but the column
        // now claims u64::MAX nulls — more nulls than rows, and big enough
        // that a naive sum wraps to something "harmless".
        let corrupted = ColumnChunkMetaData::builder(schema_descr.column(0).clone())
            .set_statistics(Statistics::new::<i64>(
                Some(5),
                Some(5),
                None,
                Some(u64::MAX),
                false,
            ))
            .build()
            .unwrap();
        let rg = RowGroupMetaData::builder(schema_descr.into())
            .set_column_metadata(vec![corrupted])
            .set_num_rows(2)
            .build()
            .unwrap();
        let meta = ParquetMetaData::new(footer.file_metadata().clone(), vec![rg]);
        assert_eq!(footer_column_range(&meta, "k", &DataType::Int64), None);
    }

    #[test]
    fn a_group_without_null_counts_leaves_the_total_unknown() {
        use parquet::file::metadata::{ColumnChunkMetaData, ParquetMetaData, RowGroupMetaData};
        use parquet::file::statistics::Statistics;
        let footer = footer_of(
            &[one_column(
                "k",
                Arc::new(Int64Array::from(vec![Some(9), Some(7)])),
            )],
            default_props(),
        );
        let schema_descr = footer.file_metadata().schema_descr().clone();
        // Third-party writers may omit null counts entirely: the bounds stay
        // usable but the total must become unknown (FFI -1), never "zero".
        let stripped = ColumnChunkMetaData::builder(schema_descr.column(0).clone())
            .set_statistics(Statistics::new::<i64>(Some(9), Some(9), None, None, false))
            .build()
            .unwrap();
        let rg = RowGroupMetaData::builder(schema_descr.into())
            .set_column_metadata(vec![stripped])
            .set_num_rows(2)
            .build()
            .unwrap();
        let meta = ParquetMetaData::new(footer.file_metadata().clone(), vec![rg]);
        assert_eq!(
            footer_column_range(&meta, "k", &DataType::Int64),
            Some(ColumnRange {
                min: 9,
                max: 9,
                null_count: None
            })
        );
    }

    #[test]
    fn a_date_column_ranges_over_days() {
        let footer = footer_of(
            &[one_column(
                "d",
                Arc::new(arrow::array::Date32Array::from(vec![19448, 19450])),
            )],
            default_props(),
        );
        assert_eq!(
            footer_column_range(&footer, "d", &DataType::Date32),
            Some(ColumnRange {
                min: 19448,
                max: 19450,
                null_count: Some(0)
            })
        );
    }

    #[test]
    fn a_column_stored_unlike_its_declared_type_has_no_range() {
        let ints = footer_of(
            &[one_column("k", Arc::new(Int32Array::from(vec![1, 2])))],
            default_props(),
        );
        assert_eq!(footer_column_range(&ints, "k", &DataType::Int64), None);
        assert_eq!(footer_column_range(&ints, "k", &DataType::Date32), None);
        let unsigned = footer_of(
            &[one_column(
                "k",
                Arc::new(arrow::array::UInt32Array::from(vec![1, u32::MAX])),
            )],
            default_props(),
        );
        assert_eq!(footer_column_range(&unsigned, "k", &DataType::Int32), None);
        let small = footer_of(
            &[one_column(
                "k",
                Arc::new(arrow::array::Int16Array::from(vec![1, 2])),
            )],
            default_props(),
        );
        assert_eq!(footer_column_range(&small, "k", &DataType::Int32), None);
        let strings = footer_of(
            &[one_column("k", Arc::new(StringArray::from(vec!["a", "b"])))],
            default_props(),
        );
        assert_eq!(footer_column_range(&strings, "k", &DataType::Int64), None);
        assert_eq!(
            footer_column_range(&ints, "missing", &DataType::Int32),
            None
        );
    }

    #[test]
    fn a_footer_without_statistics_has_no_range() {
        let props = parquet::file::properties::WriterProperties::builder()
            .set_statistics_enabled(parquet::file::properties::EnabledStatistics::None)
            .build();
        let footer = footer_of(
            &[one_column("k", Arc::new(Int64Array::from(vec![1, 2])))],
            props,
        );
        assert_eq!(footer_column_range(&footer, "k", &DataType::Int64), None);
    }

    #[test]
    fn a_nested_field_is_not_taken_for_a_top_level_column() {
        let inner = arrow::array::StructArray::from(vec![(
            Arc::new(Field::new("k", DataType::Int64, true)),
            Arc::new(Int64Array::from(vec![1, 2])) as arrow::array::ArrayRef,
        )]);
        let footer = footer_of(&[one_column("s", Arc::new(inner))], default_props());
        assert_eq!(footer_column_range(&footer, "k", &DataType::Int64), None);
    }

    fn plan_of(name: &str, filters: Vec<FilterSpec>) -> ScanPlan {
        let opened = open_table(&fixture(name), None, None).unwrap();
        plan_scan(&opened, &HudiQueryArgs::default(), filters).unwrap()
    }

    fn partition(value: &str) -> Vec<FilterSpec> {
        vec![FilterSpec {
            column: "byteField".into(),
            op: "=".into(),
            values: vec![value.into()],
        }]
    }

    #[test]
    fn a_plan_of_one_base_file_bounds_its_columns() {
        let plan = plan_of("cow_v6_simplekeygen_nonhivestyle", partition("20"));
        assert_eq!(plan.slices.len(), 1);
        assert_eq!(
            plan.column_range("intField", &DataType::Int32),
            Some(ColumnRange {
                min: 25000,
                max: 25000,
                null_count: Some(0)
            })
        );
        // 2023-04-02
        assert_eq!(
            plan.column_range("dateField", &DataType::Date32),
            Some(ColumnRange {
                min: 19449,
                max: 19449,
                null_count: Some(0)
            })
        );
        assert_eq!(plan.column_range("name", &DataType::Utf8), None);
    }

    #[test]
    fn a_plan_of_several_files_or_a_log_file_bounds_nothing() {
        let all = plan_of("cow_v6_simplekeygen_nonhivestyle", Vec::new());
        assert!(all.slices.len() > 1);
        assert_eq!(all.column_range("intField", &DataType::Int32), None);
        let merged = plan_of("mor_v6_simplekeygen_nonhivestyle", partition("10"));
        assert_eq!(merged.slices.len(), 1);
        assert!(!merged.slices[0].log_files.is_empty());
        assert_eq!(merged.column_range("intField", &DataType::Int32), None);
        let base_only = plan_of("mor_v6_simplekeygen_nonhivestyle", partition("20"));
        assert_eq!(
            base_only.column_range("intField", &DataType::Int32),
            Some(ColumnRange {
                min: 25000,
                max: 25000,
                null_count: Some(0)
            })
        );
    }
}
