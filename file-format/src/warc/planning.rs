use futures::{StreamExt, stream};
use open_arrow_access_core::{
    Accessor, ByteReadRequest, ByteReader, OrderRequirement, ReadRequest, ReaderFactory,
    RecordMetadata, Result, ScanPlan, StreamReader, async_trait, into_async_read,
};

use super::{WarcArrowAccessor, batch::WarcBatchBuilder, decode_error};

use crate::scan::chunks::RecordChunks;

type RawRecord = (warc::RawRecordHeader, Vec<u8>);

#[async_trait]
impl<B> crate::scan::FileScanPlanner for WarcArrowAccessor<B>
where
    B: Accessor<Request = ByteReadRequest, Reader = dyn ByteReader>,
{
    async fn plan_file_scan(&self, request: ReadRequest) -> Result<ScanPlan> {
        let schema = self.binding.factory().prepare(&request)?;
        let metadata = RecordMetadata {
            schema,
            source: Some(request.object.clone()),
        };
        // WARC parsing only consumes bytes forward, so skip the eager length
        // lookup: HTTP backends then read the whole object with a single GET.
        let input = self
            .binding
            .storage()
            .open_sequential(ByteReadRequest::from(&request))
            .await?;
        let records = warc::WarcReader::new(into_async_read(input, "read_warc")).iter_raw_records();
        let records = stream::try_unfold(records, |mut records| async move {
            Ok(records
                .next()
                .await
                .transpose()
                .map_err(decode_error)?
                .map(|record| (record, records)))
        })
        .boxed();
        let plan = RecordChunks::new(records).into_plan(
            metadata,
            request.options.batch_size.get(),
            self.partition_options.target_bytes.get(),
            record_size,
            move |records, metadata| {
                Box::pin(async move {
                    let mut batch = WarcBatchBuilder::new(metadata.schema.clone(), records.len());
                    let source = metadata.source.as_ref().unwrap().locator();
                    for (headers, body) in records {
                        batch.append(headers, body, source)?;
                    }
                    let batch = batch.finish()?;
                    Ok(Box::new(StreamReader::records(
                        stream::iter([Ok(batch)]),
                        metadata,
                        OrderRequirement::Reorderable,
                    ))
                        as Box<dyn open_arrow_access_core::RecordReader>)
                })
            },
        );
        Ok(plan.with_ordering(self.capability().ordering))
    }
}

// Approximate serialized size after the parser normalizes header spelling/duplicates.
// Includes all retained headers, not just projected columns; one record may exceed the target.
fn record_size((headers, body): &RawRecord) -> usize {
    headers.headers.iter().fold(
        body.len()
            .saturating_add(headers.version.len())
            .saturating_add(13),
        |size, (name, value)| {
            size.saturating_add(name.as_str().len())
                .saturating_add(value.len())
                .saturating_add(4)
        },
    )
}
