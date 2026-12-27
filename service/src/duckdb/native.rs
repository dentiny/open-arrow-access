//! Direct transfer for DuckDB bindings built against the same Arrow major.
//! These signatures enforce type identity at compile time.
use ::duckdb::arrow::record_batch::RecordBatch as DbBatch;
use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use open_arrow_access_core::Result;

pub(crate) fn to_db(batch: RecordBatch) -> Result<DbBatch> {
    Ok(batch)
}

pub(crate) fn from_db(batch: DbBatch) -> Result<RecordBatch> {
    Ok(batch)
}

pub(crate) fn schema(schema: ::duckdb::arrow::datatypes::SchemaRef) -> Result<SchemaRef> {
    Ok(schema)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{ArrayRef, Int32Array};
    use std::sync::Arc;

    #[test]
    fn keeps_the_original_column() {
        let column: ArrayRef = Arc::new(Int32Array::from(vec![Some(1), None]));
        let batch = RecordBatch::try_from_iter([("id", column.clone())]).unwrap();
        let restored = from_db(to_db(batch).unwrap()).unwrap();
        assert!(Arc::ptr_eq(&column, restored.column(0)));
    }
}
