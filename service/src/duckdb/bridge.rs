//! DuckDB 1.5.6 on crates.io returns Arrow 58. Keep the service API on
//! Arrow 59. A binding built with matching types bypasses serialization.
use ::duckdb::arrow::record_batch::RecordBatch as DbBatch;
use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use open_arrow_access_core::{Error, ErrorKind, Result};
use std::any::Any;

fn invalid(e: impl std::fmt::Display) -> Error {
    Error::new(ErrorKind::Io, "duckdb_arrow_ipc", e.to_string())
}

fn encode(batch: &RecordBatch) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    let mut writer =
        arrow::ipc::writer::StreamWriter::try_new(&mut bytes, &batch.schema()).map_err(invalid)?;
    writer.write(batch).map_err(invalid)?;
    writer.finish().map_err(invalid)?;
    drop(writer);
    Ok(bytes)
}

pub(crate) fn to_db(batch: RecordBatch) -> Result<DbBatch> {
    if let Some(native) = (&batch as &dyn Any).downcast_ref::<DbBatch>() {
        return Ok(native.clone());
    }
    let bytes = encode(&batch)?;
    ::duckdb::arrow::ipc::reader::StreamReader::try_new(bytes.as_slice(), None)
        .map_err(invalid)?
        .next()
        .ok_or_else(|| invalid("missing IPC batch"))?
        .map_err(invalid)
}

pub(crate) fn from_db(batch: DbBatch) -> Result<RecordBatch> {
    if let Some(native) = (&batch as &dyn Any).downcast_ref::<RecordBatch>() {
        return Ok(native.clone());
    }
    let mut bytes = Vec::new();
    {
        let mut writer =
            ::duckdb::arrow::ipc::writer::StreamWriter::try_new(&mut bytes, &batch.schema())
                .map_err(invalid)?;
        writer.write(&batch).map_err(invalid)?;
        writer.finish().map_err(invalid)?;
    }
    arrow::ipc::reader::StreamReader::try_new(bytes.as_slice(), None)
        .map_err(invalid)?
        .next()
        .ok_or_else(|| invalid("missing IPC batch"))?
        .map_err(invalid)
}

pub(crate) fn schema(schema: ::duckdb::arrow::datatypes::SchemaRef) -> Result<SchemaRef> {
    Ok(from_db(DbBatch::new_empty(schema))?.schema())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{ArrayRef, StringArray};
    use std::sync::Arc;

    #[test]
    fn preserves_schema_nulls_and_sliced_values() {
        let values = StringArray::from(vec![Some("skip"), None, Some("α")]);
        let batch = RecordBatch::try_from_iter([("value", Arc::new(values) as ArrayRef)])
            .unwrap()
            .slice(1, 2);
        let original = batch
            .schema()
            .as_ref()
            .clone()
            .with_metadata([("key".to_string(), "value".to_string())].into());
        let batch = batch.with_schema(Arc::new(original)).unwrap();
        let db = to_db(batch.clone()).unwrap();
        assert_eq!(schema(db.schema()).unwrap(), batch.schema());
        assert_eq!(from_db(db).unwrap(), batch);
    }
}
