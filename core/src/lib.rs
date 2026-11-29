//! Shared contracts with no dependency on a storage backend or file format.

mod accessor;
mod async_read;
mod async_seek;
mod attachment_cell;
mod binary;
mod blob;
mod bound_source;
mod byte_position;
mod capability;
mod decode_batches;
mod document;
mod error;
mod factory_accessor;
mod field_index;
mod layer;
mod list_files;
pub mod metrics;
mod next_nonempty;
mod positioned_async_read;
mod positioned_batch;
mod prepared_source;
mod project_batch;
mod read_all;
mod read_chunks;
mod read_lines;
mod read_object;
mod read_state;
mod reader;
mod reader_factory;
mod record_batch;
mod record_batch_builder;
mod record_stream;
mod request;
mod retained_reader;
mod statistics;
mod stream_reader;
mod validation;

pub use accessor::{Accessor, ByteAccessor, ObjectStream};
pub use async_read::into_async_read;
pub use async_seek::{SeekableInput, into_async_seek};
pub use attachment_cell::{AttachmentCell, AttachmentCellAccessor, AttachmentDataType};
pub use binary::BinaryDecoder;
pub use blob::{
    BLOB_BYTES_VALUE, BLOB_METADATA_KEY, BLOB_METADATA_VALUE, BLOB_URI_VALUE, blob_bytes_field,
    blob_uri_field,
};
pub use bound_source::BoundSource;
pub use byte_position::BytePosition;
pub use capability::{Capability, OrderRequirement, RecordCapability};
pub use decode_batches::{BatchDecoder, decode_batches};
pub use document::{DocumentAccessor, DocumentDecoder};
pub use error::{Error, ErrorKind, Result, empty_chunk};
pub use factory_accessor::FactoryAccessor;
pub use field_index::FieldNameIndex;
pub use layer::{AccessorExt, Layer};
pub use list_files::list_files;
pub use next_nonempty::next_nonempty;
pub use positioned_async_read::{
    PositionObserver, PositionedAsyncRead, into_positioned_async_read,
};
pub use positioned_batch::{PositionedBatch, PositionedRecordReader};
pub use prepared_source::PreparedSource;
pub use project_batch::project_batch;
pub use read_all::read_all;
pub use read_chunks::read_chunks;
pub use read_lines::read_lines;
pub use read_object::read_object;
pub use read_state::ReadState;
pub use reader::{
    ByteMetadata, ByteReader, Reader, RecordMetadata, RecordReader, RecordStream, into_stream,
};
pub use reader_factory::{FactoryToken, ReaderFactory, ReaderFactoryExt};
pub use record_batch::record_batch_with_rows;
pub use record_batch_builder::{FieldValue, RecordBatchBuilder, RecordBatchRow};
pub use record_stream::{
    map_positioned_reader, map_record_reader, map_record_stream, record_stream_reader,
    schema_checked_reader,
};
pub use request::{
    ByteReadOptions, ByteReadRequest, DEFAULT_BATCH_SIZE, ListRequest, ObjectRef, ReadOptions,
    ReadOptionsProvider, ReadRequest, ResolvedProjection,
};
pub use statistics::{ScanStatistics, Statistic, StatisticsProvider};
pub use stream_reader::{StreamReader, bytes_reader};
pub use validation::{validate_byte_range, validate_schema};

pub use arrow_array::RecordBatch;
pub use arrow_schema::{Schema, SchemaRef};
pub use async_trait::async_trait;
pub use bytes::Bytes;

mod selection_accessor;
pub use selection_accessor::SelectionAccessor;

mod scan;
pub use scan::{
    EmissionPolicy, ParallelReadOptions, ScanPartition, ScanPlan, ScanPlanner, scan_partition,
};
