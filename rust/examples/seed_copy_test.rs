//! Seed the tables used by test/hudi_copy.py through the hudi-rs API.

use std::error::Error;
use std::path::PathBuf;
use std::sync::Arc;

use arrow::array::{ArrayRef, Int64Array, StringArray};
use arrow::record_batch::RecordBatch;
use hudi::config::table::TableTypeValue;
use hudi::table::Table;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let root = PathBuf::from(
        std::env::args_os()
            .nth(1)
            .ok_or("expected an output directory")?,
    );
    for (name, kind) in [
        ("cow", TableTypeValue::CopyOnWrite),
        ("mor", TableTypeValue::MergeOnRead),
    ] {
        let path = root.join(name);
        let uri = url::Url::from_directory_path(&path).map_err(|_| "expected an absolute path")?;
        let mut table = Table::create(uri.as_str())
            .with_table_name(name)
            .with_table_type(kind)
            .with_record_key_fields(["id"])
            .with_ordering_fields(["id"])
            .create()
            .await?;
        let seed = RecordBatch::try_from_iter([
            ("id", Arc::new(Int64Array::from(vec![1])) as ArrayRef),
            (
                "label",
                Arc::new(StringArray::from(vec!["seed"])) as ArrayRef,
            ),
        ])?;
        table.append([seed]).await?;
    }
    Ok(())
}
