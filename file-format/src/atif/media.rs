//! Optional materialization of ATIF image and audio references.
mod resolve;

use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, ListArray, StructArray, builder::LargeBinaryBuilder, cast::AsArray,
};
use arrow_schema::{ArrowError, DataType, FieldRef, SchemaRef};
use futures::{TryStreamExt, future::BoxFuture};
use open_arrow_access_core::{
    Accessor, ByteReadRequest, ByteReader, Error, ErrorKind, Layer, ReadRequest, RecordBatch,
    RecordCapability, RecordMetadata, RecordReader, Result, StreamReader, async_trait, into_stream,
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
        let resolver = Resolver::new(self.media.clone(), &request);
        let input = self.inner.open(request).await?;
        let mut metadata = input.metadata().clone();
        let Some(index) = materialize_schema(&mut metadata.schema) else {
            return Ok(input);
        };
        let capability = input.capability();
        let schema = metadata.schema.clone();
        let stream = into_stream(input).and_then(move |batch| {
            let resolver = resolver.clone();
            let schema = schema.clone();
            async move {
                let mut columns = batch.columns().to_vec();
                columns[index] = resolver
                    .rewrite(&columns[index], schema.field(index).data_type())
                    .await?;
                RecordBatch::try_new(schema, columns).map_err(arrow_error)
            }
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
    fn embedded(field: &FieldRef, path: &str) -> FieldRef {
        let ty = match field.data_type() {
            DataType::Utf8
                if matches!(
                    path,
                    "steps.message.source.path" | "steps.observation.results.content.source.path"
                ) =>
            {
                DataType::LargeBinary
            }
            DataType::List(item) => DataType::List(embedded(item, path)),
            DataType::Struct(fields) => DataType::Struct(
                fields
                    .iter()
                    .map(|f| embedded(f, &format!("{path}.{}", f.name())))
                    .collect(),
            ),
            _ => return field.clone(),
        };
        Arc::new(field.as_ref().clone().with_data_type(ty))
    }

    let index = schema.index_of("steps").ok()?;
    let mut fields = schema.fields.to_vec();
    fields[index] = embedded(&fields[index], "steps");
    Arc::make_mut(schema).fields = fields.into();
    Some(index)
}

impl Resolver {
    // AtifAccessor produces complete, unsliced lists. Reuse all offsets, validity
    // bitmaps and unchanged columns, including the binary text fields.
    fn rewrite<'a>(
        &'a self,
        array: &'a ArrayRef,
        target: &'a DataType,
    ) -> BoxFuture<'a, Result<ArrayRef>> {
        Box::pin(async move {
            if array.data_type() == target {
                return Ok(array.clone());
            }
            match target {
                DataType::List(item) => {
                    let list = array.as_list::<i32>();
                    let values = self.rewrite(list.values(), item.data_type()).await?;
                    let updated = ListArray::try_new(
                        item.clone(),
                        list.offsets().clone(),
                        values,
                        list.nulls().cloned(),
                    )
                    .map_err(arrow_error)?;
                    Ok(Arc::new(updated) as ArrayRef)
                }
                DataType::Struct(fields) => {
                    let input = array.as_struct();
                    let mut columns = Vec::with_capacity(fields.len());
                    for (field, child) in fields.iter().zip(input.columns()) {
                        if field.data_type() == &DataType::LargeBinary
                            && child.data_type() == &DataType::Utf8
                        {
                            let paths = child.as_string::<i32>();
                            let mut bytes = LargeBinaryBuilder::new();
                            for row in 0..input.len() {
                                if input.is_null(row) {
                                    bytes.append_null();
                                } else {
                                    bytes.append_value(self.read(paths.value(row)).await?);
                                }
                            }
                            columns.push(Arc::new(bytes.finish()) as ArrayRef);
                        } else {
                            columns.push(self.rewrite(child, field.data_type()).await?);
                        }
                    }
                    let updated =
                        StructArray::try_new(fields.clone(), columns, input.nulls().cloned())
                            .map_err(arrow_error)?;
                    Ok(Arc::new(updated) as ArrayRef)
                }
                _ => Err(Error::new(
                    ErrorKind::Decode,
                    "atif_media",
                    "unexpected ATIF field type",
                )),
            }
        })
    }
}
