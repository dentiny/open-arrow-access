use ::duckdb::arrow::{
    datatypes::Schema as DuckDbSchema, record_batch::RecordBatch as DuckDbBatch,
};
use arrow_array::RecordBatch;
use arrow_schema::{ArrowError, SchemaRef};
use std::io::Cursor;

pub(crate) fn from_duckdb_schema(schema: &DuckDbSchema) -> Result<SchemaRef, ArrowError> {
    let mut ipc = Vec::new();
    arrow_ipc_duckdb::writer::StreamWriter::try_new(&mut ipc, schema)
        .and_then(|mut writer| writer.finish())
        .map_err(duckdb_ipc_error)?;
    Ok(arrow_ipc::reader::StreamReader::try_new(Cursor::new(ipc), None)?.schema())
}

pub(crate) fn from_duckdb(batch: &DuckDbBatch) -> Result<RecordBatch, ArrowError> {
    let mut ipc = Vec::new();
    let mut writer = arrow_ipc_duckdb::writer::StreamWriter::try_new(&mut ipc, &batch.schema())
        .map_err(duckdb_ipc_error)?;
    writer.write(batch).map_err(duckdb_ipc_error)?;
    writer.finish().map_err(duckdb_ipc_error)?;
    arrow_ipc::reader::StreamReader::try_new(Cursor::new(ipc), None)?
        .next()
        .ok_or_else(|| ArrowError::IpcError("missing DuckDB record batch".into()))?
}

pub(crate) fn to_duckdb(batch: &RecordBatch) -> Result<DuckDbBatch, ArrowError> {
    let mut ipc = Vec::new();
    let mut writer = arrow_ipc::writer::StreamWriter::try_new(&mut ipc, &batch.schema())?;
    writer.write(batch)?;
    writer.finish()?;
    arrow_ipc_duckdb::reader::StreamReader::try_new(Cursor::new(ipc), None)
        .and_then(|mut reader| {
            reader.next().ok_or_else(|| {
                ::duckdb::arrow::error::ArrowError::IpcError("missing input record batch".into())
            })?
        })
        .map_err(duckdb_ipc_error)
}

fn duckdb_ipc_error(error: ::duckdb::arrow::error::ArrowError) -> ArrowError {
    ArrowError::ExternalError(Box::new(error))
}
