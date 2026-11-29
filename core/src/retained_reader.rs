use std::sync::Mutex;

use crate::{Error, ErrorKind, RecordMetadata, RecordReader, Result, validate_schema};

/// The metadata and optional first reader, independent of a selection's reopen policy.
/// Taking the reader releases the lock before any asynchronous work.
pub(crate) struct RetainedReader {
    pub(crate) metadata: RecordMetadata,
    reader: Mutex<Option<Box<dyn RecordReader>>>,
}

impl RetainedReader {
    pub(crate) fn new(reader: Box<dyn RecordReader>) -> Self {
        Self {
            metadata: reader.metadata().clone(),
            reader: Mutex::new(Some(reader)),
        }
    }

    pub(crate) fn take(&self) -> Result<Option<Box<dyn RecordReader>>> {
        Ok(self
            .reader
            .lock()
            .map_err(|_| {
                Error::new(
                    ErrorKind::Io,
                    "bound_source_reader",
                    "bound source state is poisoned",
                )
            })?
            .take())
    }

    pub(crate) fn validate(&self, reader: &dyn RecordReader) -> Result<()> {
        validate_schema(&reader.metadata().schema, &self.metadata.schema, || {
            Error::new(
                ErrorKind::Decode,
                "bound_source_reader",
                "source schema differs from the schema fixed at bind",
            )
        })
    }
}
