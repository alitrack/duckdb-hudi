//! Metadata-only planning for scans with hard limits. The planner normally
//! samples a footer even without predicates. Never forward those probes to
//! either DuckDB or the native store. Missing footer stats keep the file.
use futures::stream::BoxStream;
use hudi::file_group::file_slice::FileSlice;
use hudi::object_store::{
    self, path::Path, CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use hudi::table::Table;
use std::collections::HashMap;
use std::sync::Arc;

#[derive(Debug)]
pub struct MetadataOnly {
    pub inner: Arc<dyn ObjectStore>,
    pub metadata: Path,
}

impl std::fmt::Display for MetadataOnly {
    fn fmt(&self, fmt: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        fmt.write_str("Hudi metadata-only planner")
    }
}

#[async_trait::async_trait]
impl ObjectStore for MetadataOnly {
    async fn get_opts(&self, path: &Path, opts: GetOptions) -> object_store::Result<GetResult> {
        if !path.prefix_matches(&self.metadata) {
            return Err(object_store::Error::Generic {
                store: "Hudi scan budget",
                source: "data file access requires an admitted plan".into(),
            });
        }
        self.inner.get_opts(path, opts).await
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn put_opts(
        &self,
        _: &Path,
        _: PutPayload,
        _: PutOptions,
    ) -> object_store::Result<PutResult> {
        Err(object_store::Error::Generic {
            store: "Hudi scan budget",
            source: "metadata planner is read-only".into(),
        })
    }
    async fn put_multipart_opts(
        &self,
        _: &Path,
        _: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        Err(object_store::Error::Generic {
            store: "Hudi scan budget",
            source: "metadata planner is read-only".into(),
        })
    }
    fn delete_stream(
        &self,
        _: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        Box::pin(futures::stream::once(async {
            Err(object_store::Error::Generic {
                store: "Hudi scan budget",
                source: "metadata planner is read-only".into(),
            })
        }))
    }
    async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> object_store::Result<()> {
        Err(object_store::Error::Generic {
            store: "Hudi scan budget",
            source: "metadata planner is read-only".into(),
        })
    }
}

fn enforce(name: &str, limit: i64, actual: u128) -> Result<(), String> {
    if limit >= 0 && actual > limit as u128 {
        return Err(format!("{name} exceeded: planned {actual}, limit {limit}"));
    }
    Ok(())
}

// Look up only the commits that produced the selected base files. A delta
// commit that merely appends log blocks does not count as a base rewrite.
async fn records(table: &Table, slices: &[FileSlice]) -> Result<u128, String> {
    let mut wanted = HashMap::new();
    for slice in slices {
        if let Some(base) = &slice.base_file {
            wanted
                .entry(base.commit_timestamp.as_str())
                .or_insert_with(std::collections::HashSet::new)
                .insert(
                    slice
                        .base_file_relative_path()
                        .map_err(|e| e.to_string())?
                        .ok_or("missing base file path")?,
                );
        }
    }
    let mut count = 0u128;
    for instant in &table.timeline.completed_commits {
        let Some(mut paths) = wanted.remove(instant.timestamp.as_str()) else {
            continue;
        };
        let json = table
            .timeline
            .get_instant_metadata_in_json(instant)
            .await
            .map_err(|e| e.to_string())?;
        let commit: serde_json::Value = serde_json::from_str(&json).map_err(|e| e.to_string())?;
        let partitions = commit["partitionToWriteStats"]
            .as_object()
            .ok_or("missing write statistics")?;
        for stats in partitions.values() {
            for stat in stats.as_array().ok_or("invalid write statistics")? {
                if let Some(path) = stat["path"].as_str() {
                    if paths.remove(path) {
                        count += u128::from(stat["numWrites"].as_u64().ok_or("missing numWrites")?);
                    }
                }
            }
        }
        if !paths.is_empty() {
            return Err("missing base file write statistics".into());
        }
    }
    if !wanted.is_empty() {
        return Err("base commit unavailable on the active timeline".into());
    }
    Ok(count)
}

pub fn check(
    table: &Table,
    slices: &[FileSlice],
    files: i64,
    rows: i64,
    bytes: i64,
) -> Result<(), String> {
    let mut count = 0u128;
    let mut size = Some(0u128);
    for slice in slices {
        let base = slice.base_file.iter().map(|f| &f.file_metadata);
        let logs = slice.log_files.iter().map(|f| &f.file_metadata);
        for metadata in base.chain(logs) {
            count += 1;
            size = size.and_then(|s| {
                metadata
                    .as_ref()
                    .filter(|m| m.size > 0)
                    .map(|m| s + u128::from(m.size))
            });
        }
    }
    enforce("max_files", files, count)?;
    if bytes >= 0 {
        enforce(
            "max_bytes",
            bytes,
            size.ok_or_else(|| {
                format!("cannot verify max_bytes (limit {bytes}): missing file size")
            })?,
        )?;
    }
    if rows >= 0 {
        let actual = crate::kernel::runtime()
            .block_on(records(table, slices))
            .map_err(|e| format!("cannot verify max_records (limit {rows}): {e}"))?;
        enforce("max_records", rows, actual)?;
    }
    Ok(())
}
