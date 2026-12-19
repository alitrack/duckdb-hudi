//! Hudi 0.7 has no independent delete mask on upsert. A statement that
//! actually selects both deletes and writes needs one replacement snapshot.
use super::*;
use arrow::array::{Array, AsArray, BooleanArray};
use arrow::compute::{filter_record_batch, not};
use futures::StreamExt;
use hudi::index::{HoodieIndex, HoodieKey};

fn text(batch: &RecordBatch, field: &str) -> Result<arrow::array::ArrayRef, String> {
    let col = batch
        .column_by_name(field)
        .ok_or_else(|| format!("missing Hudi column {field}"))?;
    arrow_cast::cast(col, &DataType::Utf8).map_err(|e| e.to_string())
}

// Never rewrite an untouched row into another partition or under another key.
fn identities(table: &Table, batch: &RecordBatch, field: &str) -> Result<Vec<HoodieKey>, String> {
    let ids = text(batch, field)?;
    let partitions = partition_fields(table);
    let paths = partitions.first().map(|p| text(batch, p)).transpose()?;
    let hive: bool = table
        .hudi_configs
        .get_or_default(HudiTableConfig::IsHiveStylePartitioning)
        .into();
    ids.as_string::<i32>()
        .iter()
        .enumerate()
        .map(|(i, id)| {
            let record_key = id
                .filter(|s| !s.is_empty())
                .ok_or("Hudi MERGE requires non-NULL record keys")?
                .to_owned();
            let partition_path = if let Some(values) = &paths {
                let value = values.as_string::<i32>().value(i);
                if values.is_null(i)
                    || value.is_empty()
                    || value.starts_with('.')
                    || !value
                        .chars()
                        .all(|c| c.is_alphanumeric() || "_- .".contains(c))
                {
                    return Err("unsupported Hudi partition value".into());
                }
                if hive {
                    format!("{}={value}", partitions[0])
                } else {
                    value.to_owned()
                }
            } else {
                String::new()
            };
            Ok(HoodieKey {
                record_key,
                partition_path,
            })
        })
        .collect()
}

pub(super) async fn apply(
    table: &mut Table,
    builder: &mut TableBuilder,
    mut batch: RecordBatch,
    mask: &BooleanArray,
) -> Result<(), String> {
    let (field, _) = write_layout(table)?;
    let markers = batch.remove_column(batch.num_columns() - 1);
    let markers = markers
        .as_string_opt::<i32>()
        .ok_or("invalid Hudi MERGE marker")?;
    let keep = not(mask).map_err(|e| e.to_string())?;
    let writes = filter_record_batch(&batch, &keep).map_err(|e| e.to_string())?;
    let schema = writes.schema();
    let original = table.get_schema().await.map_err(|e| e.to_string())?;
    if original.fields().len() != schema.fields().len()
        || original
            .fields()
            .iter()
            .zip(schema.fields())
            .any(|(a, b)| a.name() != b.name() || a.data_type() != b.data_type())
    {
        return Err("mixed Hudi MERGE requires all original columns with unchanged types".into());
    }
    if !matches!(
        schema
            .field_with_name(&field)
            .map_err(|e| e.to_string())?
            .data_type(),
        DataType::Utf8 | DataType::Int32 | DataType::Int64
    ) {
        return Err("unsupported mixed Hudi MERGE key type".into());
    }
    let mut incoming = identities(table, &writes, &field)?.into_iter();
    let mut changes = HashMap::new();
    for (i, matched) in markers.iter().enumerate() {
        let (id, path) = if mask.value(i) {
            (
                matched.ok_or("missing Hudi DELETE target")?.to_owned(),
                None,
            )
        } else {
            let key = incoming.next().ok_or("missing Hudi MERGE values")?;
            if matched.is_some_and(|s| s != key.record_key) {
                return Err("Hudi MERGE cannot change a matched record key".into());
            }
            (key.record_key, Some(key.partition_path))
        };
        if changes.insert(id, (matched.is_some(), path)).is_some() {
            return Err("Hudi MERGE requires distinct record keys".into());
        }
    }
    // overwrite concatenates its input. Bound the accumulated replacement as
    // well as the action batch already checked by CopySink.
    let mut output = Vec::new();
    let mut rows_left = 100_000usize;
    let mut bytes_left = 64 * 1024 * 1024usize;
    let mut retain = |rows: RecordBatch| -> Result<(), String> {
        rows_left = rows_left
            .checked_sub(rows.num_rows())
            .ok_or("mixed Hudi MERGE replacement exceeds 100000 rows")?;
        bytes_left = bytes_left
            .checked_sub(rows.get_array_memory_size())
            .ok_or("mixed Hudi MERGE replacement exceeds 64 MiB")?;
        output.push(rows);
        Ok(())
    };
    retain(writes)?;
    let mut stored = HashMap::new();
    let options =
        ReadOptions::default().with_hudi_option("hoodie.read.use.read_optimized.mode", "false");
    let mut stream = table
        .read_stream(&options)
        .await
        .map_err(|e| e.to_string())?;
    while let Some(rows) = stream.next().await {
        let rows = rows.map_err(|e| e.to_string())?;
        let ids = text(&rows, "_hoodie_record_key")?;
        let paths = text(&rows, "_hoodie_partition_path")?;
        // Never allow a permissive Arrow cast to turn survivor data into NULL.
        let data = align_batch(&rows, &schema)?;
        for (field, col) in schema.fields().iter().zip(data.columns()) {
            let source = rows
                .column_by_name(field.name())
                .ok_or("missing Hudi survivor column")?;
            if source.data_type() != col.data_type()
                && !is_same_values_encoding(col.data_type(), source.data_type())
            {
                return Err("mixed Hudi MERGE cannot recast stored values".into());
            }
        }
        let mut survivors = Vec::with_capacity(rows.num_rows());
        for (i, key) in identities(table, &data, &field)?.into_iter().enumerate() {
            if ids.is_null(i)
                || ids.as_string::<i32>().value(i) != key.record_key
                || paths.is_null(i)
                || paths.as_string::<i32>().value(i) != key.partition_path
            {
                return Err("Hudi stored key or partition does not match row".into());
            }
            survivors.push(!changes.contains_key(&key.record_key));
            if stored.insert(key.record_key, key.partition_path).is_some() {
                return Err("ambiguous Hudi record key across stored rows".into());
            }
        }
        if survivors.contains(&true) {
            retain(
                filter_record_batch(&data, &BooleanArray::from(survivors))
                    .map_err(|e| e.to_string())?,
            )?;
        }
    }
    drop(stream);
    let mut targets = Vec::with_capacity(changes.len());
    for (record_key, (matched, path)) in changes {
        let old = stored.get(&record_key);
        if old.is_some() != matched {
            return Err("Hudi MERGE action conflicts with record key existence".into());
        }
        if old.zip(path.as_ref()).is_some_and(|(a, b)| a != b) {
            return Err("Hudi cannot change partition path".into());
        }
        let partition_path = path
            .or_else(|| old.cloned())
            .ok_or("missing Hudi DELETE target")?;
        targets.push(HoodieKey {
            record_key,
            partition_path,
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
    // The validation scan can be long. Reject a writer that committed in the
    // meantime. As for other DML, callers must serialize external writers.
    let fresh = builder.build().await.map_err(|e| e.to_string())?;
    if fresh.timeline.completed_commits != table.timeline.completed_commits {
        return Err("Hudi snapshot changed during mixed MERGE; retry the statement".into());
    }
    table.overwrite(output).await.map_err(|e| e.to_string())?;
    Ok(())
}
