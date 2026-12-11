//! Hudi table lifecycle on S3. The writer secret is resolved before opening
//! the store. The canonical properties object publishes the table only after
//! all metadata and any CTAS data have been written.

use std::sync::Arc;

use arrow::record_batch::RecordBatch;
use futures::stream::{BoxStream, StreamExt, TryStreamExt};
use hudi::object_store::local::LocalFileSystem;
use hudi::object_store::memory::InMemory;
use hudi::object_store::path::Path;
use hudi::object_store::{
    self, CopyMode, CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, ObjectStoreExt, PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult,
    UpdateVersion,
};
use hudi::table::builder::TableBuilder;
use url::Url;

use crate::kernel::{bootstrap_table, check_table_owner, runtime, CopyWriteLease, S3WriteTarget};

const OWNER: &[u8] = b"duckdb-hudi-table-v1";
const CREATE: &[u8] = b"duckdb-create-v1";
const DROP: &[u8] = b"duckdb-drop-v1";
const RESUME_DROP: &[u8] = b"duckdb-resume-drop-v1";

fn marker(target: &S3WriteTarget) -> Path {
    target.prefix.clone().join(".hoodie").join(".duckdb-ddl")
}

fn properties(target: &S3WriteTarget) -> Path {
    target
        .prefix
        .clone()
        .join(".hoodie")
        .join("hoodie.properties")
}

fn owner(target: &S3WriteTarget) -> Path {
    target.prefix.clone().join(".hoodie").join(".duckdb-owner")
}

async fn check_owner(target: &S3WriteTarget) -> Result<(), String> {
    let owned = match target.store.get(&owner(target)).await {
        Ok(result) => result.bytes().await.map_err(|e| e.to_string())?.as_ref() == OWNER,
        Err(object_store::Error::NotFound { .. }) => false,
        Err(e) => return Err(e.to_string()),
    };
    if !owned {
        return Err("Hudi DROP requires a table created by DuckDB".into());
    }
    Ok(())
}

pub(crate) fn exists(target: &S3WriteTarget) -> Result<bool, String> {
    match runtime().block_on(target.store.head(&properties(target))) {
        Ok(_) => Ok(true),
        Err(object_store::Error::NotFound { .. }) => Ok(false),
        Err(e) => Err(e.to_string()),
    }
}

pub(crate) async fn check_writable(target: &S3WriteTarget) -> Result<(), String> {
    match target.store.head(&marker(target)).await {
        Ok(_) => Err("Hudi table has an active or incomplete S3 lifecycle operation".into()),
        Err(object_store::Error::NotFound { .. }) => Ok(()),
        Err(e) => Err(e.to_string()),
    }
}

fn check_prefix(target: &S3WriteTarget) -> Result<(), String> {
    if target.prefix.as_ref().is_empty() {
        return Err("Hudi S3 CREATE and DROP require a table prefix below the bucket root".into());
    }
    Ok(())
}

async fn remove(store: &dyn ObjectStore, path: &Path) -> object_store::Result<()> {
    match store.delete(path).await {
        Err(object_store::Error::NotFound { .. }) => Ok(()),
        result => result,
    }
}

async fn reserve(target: &S3WriteTarget, operation: &'static [u8]) -> Result<PutResult, String> {
    match target
        .store
        .put_opts(&marker(target), operation.into(), PutMode::Create.into())
        .await
    {
        Ok(result) => Ok(result),
        Err(
            object_store::Error::AlreadyExists { .. } | object_store::Error::Precondition { .. },
        ) => Err("Hudi table has an active or incomplete S3 lifecycle operation".into()),
        Err(e) => Err(e.to_string()),
    }
}

// The caller has reserved the prefix and either checked it was empty or
// verified that it contains a DuckDB-owned table. Keep the reservation until
// all deletes finish, including every per-key result of a bulk delete.
async fn clean_prefix(target: &S3WriteTarget) -> object_store::Result<()> {
    let lock = marker(target);
    let paths = target
        .store
        .list(Some(&target.prefix))
        .try_filter(move |object| futures::future::ready(object.location != lock))
        .map_ok(|object| object.location)
        .boxed();
    target
        .store
        .delete_stream(paths)
        .try_for_each(|_| async { Ok(()) })
        .await?;
    let lock = marker(target);
    if target
        .store
        .list(Some(&target.prefix))
        .try_any(|object| futures::future::ready(object.location != lock))
        .await?
    {
        return Err(object_store::Error::Generic {
            store: "S3",
            source: "Hudi table objects remained after cleanup".into(),
        });
    }
    Ok(())
}

/// Holds only the root Hudi properties and their backup privately while
/// Hudi's CTAS commit uploads its Parquet and timeline objects directly to S3.
#[derive(Debug, Clone)]
struct UnpublishedTableStore {
    remote: Arc<dyn ObjectStore>,
    unpublished: Arc<InMemory>,
    properties: Path,
    backup: Path,
}

impl UnpublishedTableStore {
    fn store(&self, path: &Path) -> &dyn ObjectStore {
        if *path == self.properties || *path == self.backup {
            self.unpublished.as_ref()
        } else {
            self.remote.as_ref()
        }
    }
}

impl std::fmt::Display for UnpublishedTableStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "unpublished Hudi table")
    }
}

#[async_trait::async_trait]
impl ObjectStore for UnpublishedTableStore {
    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.store(path).put_opts(path, payload, options).await
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        options: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.store(path).put_multipart_opts(path, options).await
    }

    async fn get_opts(&self, path: &Path, options: GetOptions) -> object_store::Result<GetResult> {
        self.store(path).get_opts(path, options).await
    }

    fn delete_stream(
        &self,
        paths: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        let stores = self.clone();
        paths
            .and_then(move |path| {
                let stores = stores.clone();
                async move {
                    remove(stores.store(&path), &path).await?;
                    Ok(path)
                }
            })
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.remote.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.remote.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.remote.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        let source = self.store(from);
        let destination = self.store(to);
        if std::ptr::eq(source, destination) {
            return source.copy_opts(from, to, options).await;
        }
        let bytes = source.get(from).await?.bytes().await?;
        let mode = match options.mode {
            CopyMode::Create => PutMode::Create,
            CopyMode::Overwrite => PutMode::Overwrite,
        };
        destination.put_opts(to, bytes.into(), mode.into()).await?;
        Ok(())
    }
}

async fn prepare_table(
    target: &S3WriteTarget,
    key: &str,
    merge_on_read: bool,
    avro: String,
    rows: Option<RecordBatch>,
) -> Result<bytes::Bytes, String> {
    // The pinned builder can create the standard Hudi metadata but cannot
    // accept an injected store until open. Generate only the empty metadata
    // locally, then let Hudi write all CTAS rows directly to the scoped store.
    let template = tempfile::tempdir().map_err(|e| e.to_string())?;
    let uri =
        Url::from_directory_path(template.path()).map_err(|_| "invalid Hudi template directory")?;
    bootstrap_table(&uri, key, merge_on_read, avro).await?;
    let source = LocalFileSystem::new_with_prefix(template.path()).map_err(|e| e.to_string())?;
    let store = Arc::new(UnpublishedTableStore {
        remote: target.store.clone(),
        unpublished: Arc::new(InMemory::new()),
        properties: properties(target),
        backup: target
            .prefix
            .clone()
            .join(".hoodie")
            .join("hoodie.properties.backup"),
    });
    let mut files = source.list(None);
    while let Some(file) = files.try_next().await.map_err(|e| e.to_string())? {
        let path = Path::parse(format!("{}/{}", target.prefix, file.location))
            .map_err(|e| e.to_string())?;
        let data = source
            .get(&file.location)
            .await
            .map_err(|e| e.to_string())?
            .bytes()
            .await
            .map_err(|e| e.to_string())?;
        store
            .put_opts(&path, data.into(), PutMode::Create.into())
            .await
            .map_err(|e| e.to_string())?;
    }

    if let Some(rows) = rows.filter(|rows| rows.num_rows() > 0) {
        let mut table = TableBuilder::from_base_uri(target.uri.as_str())
            .with_object_store(store.clone())
            .build()
            .await
            .map_err(|e| e.to_string())?;
        table.append([rows]).await.map_err(|e| e.to_string())?;
    }
    target
        .store
        .put_opts(&owner(target), OWNER.into(), PutMode::Create.into())
        .await
        .map_err(|e| e.to_string())?;
    store
        .get(&store.properties)
        .await
        .map_err(|e| e.to_string())?
        .bytes()
        .await
        .map_err(|e| e.to_string())
}

pub(crate) fn create(
    target: S3WriteTarget,
    key: &str,
    merge_on_read: bool,
    avro: String,
    rows: Option<RecordBatch>,
) -> Result<(), String> {
    check_prefix(&target)?;
    let _lease = CopyWriteLease::acquire(target.identity.clone())?;
    runtime().block_on(async {
        reserve(&target, CREATE).await?;
        let lock = marker(&target);
        let existing = target
            .store
            .list(Some(&target.prefix))
            .try_any(|object| futures::future::ready(object.location != lock))
            .await;
        match existing {
            Ok(false) => (),
            result => {
                remove(target.store.as_ref(), &lock)
                    .await
                    .map_err(|e| e.to_string())?;
                return Err(result.err().map_or_else(
                    || "Hudi CREATE target prefix is not empty".into(),
                    |e| e.to_string(),
                ));
            }
        }
        let result = match prepare_table(&target, key, merge_on_read, avro, rows).await {
            Ok(config) => target
                .store
                .put_opts(&properties(&target), config.into(), PutMode::Create.into())
                .await
                .map(|_| ())
                .map_err(|e| e.to_string()),
            Err(e) => Err(e),
        };
        if let Err(error) = result {
            // Never roll back a possibly published table after an ambiguous
            // PUT failure. Keep the reservation if its outcome is unknown.
            if matches!(
                target.store.head(&properties(&target)).await,
                Err(object_store::Error::NotFound { .. })
            ) {
                clean_prefix(&target)
                    .await
                    .map_err(|e| format!("{error}; Hudi CREATE cleanup failed: {e}"))?;
                remove(target.store.as_ref(), &lock)
                    .await
                    .map_err(|e| format!("{error}; Hudi CREATE cleanup failed: {e}"))?;
                return Err(error);
            }
            return Err(format!(
                "{error}; Hudi CREATE publication status must be checked before retrying"
            ));
        }
        remove(target.store.as_ref(), &lock).await.map_err(|e| {
            format!("Hudi table was published, but releasing the CREATE reservation failed: {e}")
        })
    })
}

pub(crate) fn drop(target: S3WriteTarget) -> Result<(), String> {
    check_prefix(&target)?;
    let _lease = CopyWriteLease::acquire(target.identity.clone())?;
    runtime().block_on(async {
        let lock = marker(&target);
        let reservation = match target.store.get(&lock).await {
            Ok(result) => {
                let version = UpdateVersion {
                    e_tag: result.meta.e_tag.clone(),
                    version: result.meta.version.clone(),
                };
                let body = result.bytes().await.map_err(|e| e.to_string())?;
                if body.as_ref() != RESUME_DROP {
                    return Err(
                        "Hudi table has an active or incomplete S3 lifecycle operation".into(),
                    );
                }
                target
                    .store
                    .put_opts(&lock, DROP.into(), PutMode::Update(version).into())
                    .await
                    .map_err(|e| e.to_string())?
            }
            Err(object_store::Error::NotFound { .. }) => {
                check_owner(&target).await?;
                let mut builder = target.builder();
                let table = builder.build().await.map_err(|e| e.to_string())?;
                check_table_owner(&table)?;
                reserve(&target, DROP).await?
            }
            Err(e) => return Err(e.to_string()),
        };

        // Unpublish first so newly opened readers cannot see partial deletion.
        let result = async {
            remove(target.store.as_ref(), &properties(&target)).await?;
            clean_prefix(&target).await?;
            remove(target.store.as_ref(), &lock).await
        }
        .await;
        if let Err(error) = result {
            let version = UpdateVersion {
                e_tag: reservation.e_tag,
                version: reservation.version,
            };
            return match target
                .store
                .put_opts(&lock, RESUME_DROP.into(), PutMode::Update(version).into())
                .await
            {
                Ok(_) => Err(format!(
                    "Hudi DROP cleanup failed: {error}; retry DROP from this attachment"
                )),
                Err(e) => Err(format!(
                    "Hudi DROP cleanup failed: {error}; could not mark it for retry: {e}"
                )),
            };
        }
        Ok(())
    })
}
