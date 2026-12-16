//! Optional materialization of ATIF image and audio references.
mod resolve;

use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, ListArray, StructArray, builder::LargeBinaryBuilder, cast::AsArray,
};
use arrow_schema::{ArrowError, DataType, FieldRef, SchemaRef};
use futures::stream;
use open_arrow_access_core::{
    Accessor, ByteReadRequest, ByteReader, Error, ErrorKind, Layer, ReadRequest, RecordBatch,
    RecordCapability, RecordMetadata, RecordReader, Result, StreamReader, async_trait,
};

use super::AtifAccessor;
use resolve::Resolver;

type Storage = dyn Accessor<Request = ByteReadRequest, Reader = dyn ByteReader>;

/// Replace ATIF message and observation media paths with `LargeBinary` payloads.
///
/// Apply directly to [`AtifAccessor`]. The supplied byte accessor receives resolved
/// paths or URLs, so it controls permitted storage backends and credentials.
/// Use a restricted accessor for untrusted inputs. Path-based documents may
/// reference absolute paths and remote URLs. URL-based remote documents may
/// only reference their own origin. Inline `data:` values never open storage.
///
/// Reads are sequential and demand-driven. Projecting out `steps` skips all
/// media I/O. Each batch holds the complete payloads, so choose a small batch
/// size for large media. The original `raw_json` and source identity are retained.
#[derive(Clone)]
pub struct AtifMediaLayer(Arc<Storage>);

impl AtifMediaLayer {
    /// Supply media storage independently of the trajectory's byte source.
    pub fn new(
        media: impl Accessor<Request = ByteReadRequest, Reader = dyn ByteReader> + 'static,
    ) -> Self {
        Self(Arc::new(media))
    }
}

/// Sequential ATIF accessor created by [`AtifMediaLayer`].
pub struct AtifMediaAccessor<B> {
    inner: AtifAccessor<B>,
    media: Arc<Storage>,
}

impl<B: Accessor<Request = ByteReadRequest, Reader = dyn ByteReader>> Layer<AtifAccessor<B>>
    for AtifMediaLayer
{
    type Layered = AtifMediaAccessor<B>;

    fn layer(&self, inner: AtifAccessor<B>) -> Self::Layered {
        AtifMediaAccessor {
            inner,
            media: self.0.clone(),
        }
    }
}

#[async_trait]
impl<B: Accessor<Request = ByteReadRequest, Reader = dyn ByteReader>> Accessor
    for AtifMediaAccessor<B>
{
    type Request = ReadRequest;
    type Reader = dyn RecordReader;

    fn capability(&self) -> RecordCapability {
        self.inner.capability()
    }

    async fn metadata(&self, request: ReadRequest) -> Result<RecordMetadata> {
        let mut metadata = self.inner.metadata(request).await?;
        materialize_schema(&mut metadata.schema);
        Ok(metadata)
    }

    async fn open(&self, request: ReadRequest) -> Result<Box<dyn RecordReader>> {
        let options = request.byte_options;
        let input = self.inner.open(request).await?;
        let mut metadata = input.metadata().clone();
        let Some(index) = materialize_schema(&mut metadata.schema) else {
            return Ok(input);
        };
        let document = metadata
            .source
            .as_ref()
            .ok_or_else(|| Error::new(ErrorKind::Decode, "atif_media", "missing ATIF source"))?;
        let resolver = Resolver::new(self.media.clone(), document.locator(), options);
        let capability = input.capability();
        let state = (input, resolver, metadata.schema.clone());
        let stream = stream::try_unfold(state, move |(mut input, resolver, schema)| async move {
            let Some(batch) = input.next().await? else {
                return Ok(None);
            };
            let (_, mut columns, _) = batch.into_parts();
            columns[index] = resolver
                .rewrite(&columns[index], schema.field(index).data_type())
                .await?;
            let batch = RecordBatch::try_new(schema.clone(), columns).map_err(arrow_error)?;
            Ok(Some((batch, (input, resolver, schema))))
        });
        Ok(Box::new(StreamReader::records_with_capability(
            stream, metadata, capability,
        )))
    }
}

fn arrow_error(error: ArrowError) -> Error {
    Error::new(ErrorKind::Decode, "atif_media", error.to_string()).with_source(error)
}

// Change only the two ContentPart.source.path leaves, preserving field metadata.
fn materialize_schema(schema: &mut SchemaRef) -> Option<usize> {
    fn embedded(field: &FieldRef, parent: &str) -> FieldRef {
        let ty = match field.data_type() {
            DataType::Utf8 if parent == "source" && field.name() == "path" => DataType::LargeBinary,
            DataType::List(item) => DataType::List(embedded(item, parent)),
            DataType::Struct(fields) => {
                DataType::Struct(fields.iter().map(|f| embedded(f, field.name())).collect())
            }
            _ => return field.clone(),
        };
        Arc::new(field.as_ref().clone().with_data_type(ty))
    }

    let index = schema.index_of("steps").ok()?;
    let mut fields = schema.fields.to_vec();
    fields[index] = embedded(&fields[index], "");
    Arc::make_mut(schema).fields = fields.into();
    Some(index)
}

impl Resolver {
    // AtifAccessor produces complete, unsliced lists. Reuse all offsets, validity
    // bitmaps and unchanged columns, including the binary text fields.
    async fn rewrite(&self, array: &ArrayRef, target: &DataType) -> Result<ArrayRef> {
        match target {
            DataType::List(item) => {
                let list = array.as_list::<i32>();
                let values = Box::pin(self.rewrite(list.values(), item.data_type())).await?;
                let list = ListArray::try_new(
                    item.clone(),
                    list.offsets().clone(),
                    values,
                    list.nulls().cloned(),
                );
                Ok(Arc::new(list.map_err(arrow_error)?))
            }
            DataType::Struct(fields) => {
                let input = array.as_struct();
                let mut columns = Vec::with_capacity(fields.len());
                for (field, child) in fields.iter().zip(input.columns()) {
                    let ty = field.data_type();
                    let column = match ty {
                        _ if ty == child.data_type() => child.clone(),
                        DataType::LargeBinary => self.payloads(input, child).await?,
                        _ => Box::pin(self.rewrite(child, ty)).await?,
                    };
                    columns.push(column);
                }
                let output = StructArray::try_new(fields.clone(), columns, input.nulls().cloned());
                Ok(Arc::new(output.map_err(arrow_error)?))
            }
            _ => Err(Error::new(
                ErrorKind::Decode,
                "atif_media",
                "unexpected ATIF field type",
            )),
        }
    }

    async fn payloads(&self, source: &StructArray, paths: &ArrayRef) -> Result<ArrayRef> {
        let paths = paths.as_string::<i32>();
        let mut bytes = LargeBinaryBuilder::new();
        for row in 0..source.len() {
            if source.is_null(row) {
                bytes.append_null();
            } else {
                bytes.append_value(self.read(paths.value(row)).await?);
            }
        }
        Ok(Arc::new(bytes.finish()))
    }
}
