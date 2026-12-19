//! Additive schema changes on v2 timelines. No file groups change, so the
//! only publication point is a create-only completed instant.
use super::*;
use chrono::{DateTime, Local, Utc};
use hudi::metadata::commit::HoodieCommitMetadata;
use hudi::object_store::PutMode;

fn timestamp(table: &Table, t: DateTime<Utc>) -> String {
    let format = "%Y%m%d%H%M%S%3f";
    if table.timezone().eq_ignore_ascii_case("local") {
        t.with_timezone(&Local).format(format).to_string()
    } else {
        t.format(format).to_string()
    }
}

// Mirror hudi-core 0.7's private timeline::util::format_timestamp. Leave
// malformed inputs to its planner for the usual timestamp diagnostic.
fn boundary(table: &Table, text: &str) -> Option<String> {
    let s = text.trim();
    if s.bytes().all(|b| b.is_ascii_digit()) && matches!(s.len(), 14 | 17) {
        return Some(s.to_owned());
    }
    let date = if let Ok(n) = s.parse::<i64>() {
        if n < 0 {
            return None;
        }
        match s.len() {
            0..=10 => DateTime::from_timestamp(n, 0)?,
            11..=13 => DateTime::from_timestamp_millis(n)?,
            14..=16 => DateTime::from_timestamp_micros(n)?,
            _ => DateTime::from_timestamp_nanos(n),
        }
    } else {
        DateTime::parse_from_rfc3339(s).ok()?.to_utc()
    };
    Some(timestamp(table, date))
}

// hudi-rs reads historical slices using the latest reader types. Preserve
// that behavior for type changes, but hide fields appended after this instant.
pub fn snapshot_schema(
    table: &Table,
    current: &SchemaRef,
    as_of: Option<&str>,
) -> Result<SchemaRef, String> {
    let Some(end) = as_of.and_then(|s| boundary(table, s)) else {
        return Ok(current.clone());
    };
    let mut timeline = table.timeline.clone();
    let n = timeline
        .completed_commits
        .partition_point(|c| c.timestamp <= end);
    if n == 0 || n == timeline.completed_commits.len() {
        return Ok(current.clone());
    }
    timeline.completed_commits.truncate(n);
    let old = runtime()
        .block_on(timeline.get_latest_schema())
        .map_err(|e| format!("cannot resolve historical Hudi schema: {e}"))?;
    let mut data = current
        .fields()
        .iter()
        .filter(|f| !f.name().starts_with("_hoodie_"));
    if !old
        .fields()
        .iter()
        .all(|f| data.next().is_some_and(|g| g.name() == f.name()))
    {
        return Ok(current.clone());
    }
    let keep = current.fields().len() - data.count();
    Ok(Arc::new(Schema::new(current.fields()[..keep].to_vec())))
}

async fn metadata(table: &Table, column: &Schema) -> Result<Vec<u8>, String> {
    let name = column.field(0).name();
    let raw = table
        .get_schema_in_avro_str()
        .await
        .map_err(|e| e.to_string())?;
    let mut schema: serde_json::Value = serde_json::from_str(&raw).map_err(|e| e.to_string())?;
    let fields = schema["fields"]
        .as_array_mut()
        .ok_or("missing Hudi schema fields")?;
    if fields.iter().any(|f| {
        f["name"]
            .as_str()
            .is_some_and(|s| s.eq_ignore_ascii_case(name))
    }) {
        return Err("Hudi column already exists".into());
    }
    let avro = arrow_avro::schema::AvroSchema::try_from(column).map_err(|e| e.to_string())?;
    let mut added: serde_json::Value =
        serde_json::from_str(&avro.json_string).map_err(|e| e.to_string())?;
    let mut field = added["fields"][0].take();
    if field["type"][0] != "null" {
        return Err("expected nullable Avro field".into());
    }
    field["default"] = serde_json::Value::Null;
    fields.push(field);
    let json = schema.to_string();
    let resolved =
        hudi::schema::resolver::avro_json_to_arrow_schema(&json).map_err(|e| e.to_string())?;
    let original = table.get_schema().await.map_err(|e| e.to_string())?;
    if resolved.fields().len() != original.fields().len() + 1
        || !resolved.fields().starts_with(original.fields())
        || resolved.field(original.fields().len()).data_type() != column.field(0).data_type()
    {
        return Err("incompatible Hudi column addition".into());
    }
    HoodieCommitMetadata {
        version: Some(1),
        operation_type: Some("ALTER_SCHEMA".into()),
        compacted: Some(false),
        partition_to_write_stats: Some(HashMap::new()),
        partition_to_replace_file_ids: None,
        extra_metadata: Some(HashMap::from([("schema".into(), json)])),
    }
    .to_avro_bytes()
    .map_err(|e| e.to_string())
}

pub fn add_column(
    target: &str,
    secret: &[(String, String)],
    column: &Schema,
    expected: &str,
) -> Result<(), String> {
    if column.fields().len() != 1 {
        return Err("expected one Hudi column".into());
    }
    let name = column.field(0).name();
    if name.is_empty()
        || name.to_ascii_lowercase().starts_with("_hoodie_")
        || !name
            .bytes()
            .enumerate()
            .all(|(i, c)| c == b'_' || c.is_ascii_alphabetic() || i > 0 && c.is_ascii_digit())
    {
        return Err("invalid or reserved Hudi column name".into());
    }
    let (mut builder, _lease) = bind_write_target(target, secret)?;
    runtime().block_on(async {
        let table = builder.build().await.map_err(|e| e.to_string())?;
        if expected == "unknown" || expected != table_snapshot_id(&table) {
            return Err("Hudi snapshot changed before ADD COLUMN".into());
        }
        write_layout(&table)?;
        let dir = active_timeline_dir(&table.hudi_configs)?;
        if dir != ".hoodie/timeline" {
            return Err("ADD COLUMN requires the standard layout 2 timeline".into());
        }
        let bytes = metadata(&table, column).await?;
        let store: Arc<dyn ObjectStore> = if target.starts_with("s3://") {
            S3WriteTarget::bind(target, secret)?.store
        } else {
            Arc::new(object_store::local::LocalFileSystem::new())
        };
        let action = if table.is_mor() {
            "deltacommit"
        } else {
            "commit"
        };
        let now = timestamp(&table, Utc::now());
        if expected != "no_commit" && now.as_str() <= expected {
            return Err("Hudi clock has not advanced; retry ADD COLUMN".into());
        }
        let path = store_path(&table.base_url(), &format!("{dir}/{now}_{now}.{action}"))?;
        let fresh = builder.build().await.map_err(|e| e.to_string())?;
        if table_snapshot_id(&fresh) != expected {
            return Err("Hudi snapshot changed during ADD COLUMN".into());
        }
        store
            .put_opts(&path, bytes.into(), PutMode::Create.into())
            .await
            .map_err(|e| format!("cannot publish Hudi schema: {e}"))?;
        Ok(())
    })
}
