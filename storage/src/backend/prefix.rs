//! Open a bounded prefix through the backend's native range operation.
//!
//! The backend receives the range before constructing or signing its request.
//! HTTP response validation is separate from backend-independent range I/O.

use crate::validation::{self, HttpPrefixResponse};
use http::{Method, Request, Response, StatusCode, header};
use opendal::{
    Buffer, HttpBody, HttpTransport, HttpTransporter, Metadata, OperationContext, Operator,
    raw::{Layer, OpRead, Service, Servicer, normalize_path, oio},
};

/// Owns a bootstrap response until its prefix is consumed or dropped.
/// Native range I/O preserves the operator's policies and backend signing.
pub(super) struct PrefixReader {
    metadata: Metadata,
    stream: Box<dyn oio::ReadStreamDyn>,
    /// Maximum bytes requested by the bootstrap range. The whole-object length
    /// lives in metadata; a smaller object returns fewer than requested_size bytes.
    requested_size: u64,
}

impl PrefixReader {
    /// None means the backend needs the known-length fallback: either it rejects
    /// an oversized prefix or does not return metadata while opening a range.
    pub(super) async fn open(
        operator: Operator,
        path: &str,
        requested_size: usize,
    ) -> opendal::Result<Option<Self>> {
        use oio::Read as _;

        let operator = operator.layer(HttpPrefixValidationLayer(requested_size));
        let path = normalize_path(path);
        validation::validate_read_path(&path)?;
        let reader = operator
            .service()
            .read(operator.context(), &path, OpRead::default())?;
        let (response, stream) = match reader.open((0..requested_size as u64).into()).await {
            Ok(response) => response,
            Err(error) if error.kind() == opendal::ErrorKind::RangeNotSatisfied => return Ok(None),
            Err(error) => return Err(error),
        };
        Ok(response.into_metadata().map(|metadata| Self {
            metadata,
            stream,
            requested_size: requested_size as u64,
        }))
    }

    pub(super) fn metadata(&self) -> &Metadata {
        &self.metadata
    }

    /// Consuming self releases the response before subsequent ranges are opened.
    pub(super) async fn read(mut self) -> opendal::Result<Buffer> {
        let expected = self.metadata.content_length().min(self.requested_size);
        Self::collect(&mut self.stream, expected, expected == self.requested_size).await
    }

    // Short service streams cannot be polled to EOF: OpenDAL would enforce the
    // original, larger requested range there. HTTP bodies can always be drained.
    async fn collect(
        stream: &mut impl oio::ReadStream,
        expected: u64,
        drain_to_eof: bool,
    ) -> opendal::Result<Buffer> {
        let mut buffers = Vec::new();
        let mut received = 0;
        while drain_to_eof || received < expected {
            let buffer = stream.read().await?;
            if buffer.is_empty() {
                break;
            }
            validation::validate_prefix_chunk_length(buffer.len() as u64, expected - received)?;
            received += buffer.len() as u64;
            buffers.push(buffer);
        }
        validation::validate_prefix_read_length(received, expected)?;
        Ok(buffers.into_iter().flatten().collect())
    }
}

#[derive(Debug)]
struct HttpPrefixValidationLayer(usize);

impl Layer for HttpPrefixValidationLayer {
    fn apply_context(&self, _: Servicer, context: OperationContext) -> OperationContext {
        let transport = HttpTransporter::new(PrefixTransport {
            inner: context.http_transport().clone(),
            requested_size: self.0 as u64,
        });
        context.with_http_transport(transport)
    }
}

struct PrefixTransport {
    inner: HttpTransporter,
    requested_size: u64,
}

impl HttpTransport for PrefixTransport {
    async fn fetch(&self, request: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
        // Only inspect the prefix operation. Authentication and other auxiliary
        // requests, as well as non-HTTP backends, retain their own behavior.
        let expected_range = format!("bytes=0-{}", self.requested_size - 1);
        if request.method() != Method::GET
            || !request
                .headers()
                .get(header::RANGE)
                .is_some_and(|range| range == expected_range.as_str())
        {
            return self.inner.fetch(request).await;
        }
        let mut response = self.inner.fetch(request).await?;
        let response_kind = validation::validate_http_prefix_response(
            response.status(),
            response.headers(),
            self.requested_size,
        )?;
        if matches!(response_kind, HttpPrefixResponse::Empty) {
            // Drain before replacing the response to release its HTTP permit.
            response.body_mut().to_buffer().await?;
            return Ok(Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_LENGTH, 0)
                .body(HttpBody::new(futures::stream::empty(), Some(0)))
                .unwrap());
        }
        if let HttpPrefixResponse::Short(length) = response_kind {
            // The caller cannot poll the bounded service stream to EOF for a
            // short object: CompleteReader would reject its legal short range.
            // Validate EOF before yielding the final bytes, but do so lazily:
            // draining here puts the entire download inside Read::open's I/O
            // timeout, even when the response is making steady progress.
            if length == 0 {
                PrefixReader::collect(response.body_mut(), 0, true).await?;
            } else {
                let body = std::mem::replace(
                    response.body_mut(),
                    HttpBody::new(futures::stream::empty(), Some(0)),
                );
                *response.body_mut() = validated_short_body(body, length);
            }
        }
        Ok(response)
    }
}

fn validated_short_body(body: HttpBody, length: u64) -> HttpBody {
    let stream = futures::stream::try_unfold((body, length), |(mut body, remaining)| async move {
        let buffer = oio::ReadStream::read(&mut body).await?;
        validation::validate_prefix_chunk_length(buffer.len() as u64, remaining)?;
        if buffer.is_empty() {
            validation::validate_prefix_read_length(0, remaining)?;
            return Ok(None);
        }
        let remaining = remaining - buffer.len() as u64;
        if remaining == 0 {
            // PrefixReader stops at the declared short length, so check for
            // excess bytes/late errors before handing it the last chunk.
            // The returned stream's per-read timeout still covers this wait.
            PrefixReader::collect(&mut body, 0, true).await?;
        }
        Ok(Some((buffer, (body, remaining))))
    });
    HttpBody::new(Box::pin(stream), Some(length))
}
