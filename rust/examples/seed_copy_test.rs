//! Seed the tables used by test/hudi_copy.py through the hudi-rs API.

use std::error::Error;
use std::sync::Arc;

use arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use hudi::config::table::TableTypeValue;
use hudi::table::Table;

fn record(label: &str) -> Result<RecordBatch, arrow::error::ArrowError> {
    RecordBatch::try_from_iter([
        ("id", Arc::new(Int64Array::from(vec![1])) as ArrayRef),
        (
            "label",
            Arc::new(StringArray::from(vec![label])) as ArrayRef,
        ),
    ])
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let root = std::env::args().nth(1).ok_or("expected an output URI")?;
    for (name, kind) in [
        ("cow", TableTypeValue::CopyOnWrite),
        ("mor", TableTypeValue::MergeOnRead),
    ] {
        if !root.starts_with("s3://") {
            for (hive, suffix) in [false, true]
                .into_iter()
                .flat_map(|hive| ["part", "complex", "multi"].map(|suffix| (hive, suffix)))
            {
                let multi = suffix == "multi";
                let part = format!("{name}_{suffix}_{hive}");
                let path = format!("{root}/{part}");
                let fields = if multi {
                    vec!["region", "zone"]
                } else {
                    vec!["region"]
                };
                let mut builder = Table::create(&path)
                    .with_table_name(&part)
                    .with_table_type(kind.clone())
                    .with_partition_fields(fields)
                    .with_hive_style_partitioning(hive)
                    .with_record_key_fields(["id"])
                    .with_ordering_fields(["id"]);
                if suffix == "part" && !hive {
                    // The legacy encoding option affects COMPLEX and SPARK_SQL only.
                    builder = builder
                        .with_table_version(8)
                        .with_option("hoodie.write.complex.keygen.new.encoding", "true");
                } else {
                    builder = builder.with_table_version(9);
                }
                let mut partitioned = builder.create().await?;
                if suffix == "complex" {
                    // The builder chooses SIMPLE for one key and one partition field.
                    // Change the declaration on the empty table, then reopen it so
                    // the writer generates every fixture row using COMPLEX keys.
                    // The checksum covers the database and table names only.
                    let properties = format!("{path}/.hoodie/hoodie.properties");
                    let original = std::fs::read_to_string(&properties)?;
                    let updated = original.replace(
                        "hoodie.table.keygenerator.type=SIMPLE\n",
                        "hoodie.table.keygenerator.type=COMPLEX\n",
                    );
                    assert_ne!(original, updated, "fixture must start with SIMPLE keygen");
                    std::fs::write(properties, updated)?;
                    partitioned = Table::new(&path).await?;
                }
                let mut columns = vec![
                    ("id", Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef),
                    (
                        "label",
                        Arc::new(StringArray::from(vec!["a", "b"])) as ArrayRef,
                    ),
                    (
                        "region",
                        Arc::new(StringArray::from(vec!["east", "west"])) as ArrayRef,
                    ),
                ];
                if multi {
                    columns.push(("zone", Arc::new(Int64Array::from(vec![10, 20])) as ArrayRef));
                }
                partitioned
                    .append([RecordBatch::try_from_iter(columns)?])
                    .await?;
            }
        }
        let mut builder = Table::create(format!("{}/{name}", root.trim_end_matches('/')))
            .with_table_name(name)
            .with_table_type(kind)
            .with_record_key_fields(["id"])
            .with_ordering_fields(["id"]);
        if root.starts_with("s3://") {
            for key in [
                "AWS_ACCESS_KEY_ID",
                "AWS_SECRET_ACCESS_KEY",
                "AWS_ENDPOINT",
                "AWS_REGION",
                "AWS_ALLOW_HTTP",
                "AWS_VIRTUAL_HOSTED_STYLE_REQUEST",
            ] {
                builder =
                    builder.with_storage_option(key.to_ascii_lowercase(), std::env::var(key)?);
            }
        }
        let mut table = builder.create().await?;
        table.append([record("seed")?]).await?;
        if root.starts_with("s3://") && name == "mor" {
            table.upsert([record("seed-updated")?]).await?;
        }
    }
    Ok(())
}
