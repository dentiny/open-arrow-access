use open_arrow_access_core::{
    Accessor, ByteReadRequest, ByteReader, ReadRequest, RecordMetadata, ResolvedProjection, Result,
    async_trait,
};

pub(crate) struct ResolvedFormat<F> {
    pub format: F,
    pub input: Box<dyn ByteReader>,
}

pub(crate) struct ResolvedScan<F> {
    pub format: F,
    pub input: Box<dyn ByteReader>,
    pub metadata: RecordMetadata,
}

/// Resolve a format's schema before decoding or partitioning an opened input.
///
/// An explicit schema leaves the input unread. Otherwise, implementations infer a
/// fixed schema from a bounded sample and return a configured format together
/// with input that replays the sample before continuing the same source. Replay
/// may use a canonical representation; the returned format must match those
/// bytes and the reader metadata must describe that representation.
///
/// Returns `None` when inference reaches EOF without records.
/// Format-specific state, such as CSV header handling, belongs in the returned
/// format. Callers validate configuration before opening storage and resolve
/// projection against the resulting schema after this operation.
#[async_trait]
pub(crate) trait SchemaInference: Sized + Send + Sync {
    /// Validate scan configuration before I/O; an inferred schema is resolved later.
    fn prepare_scan(&self, request: &ReadRequest) -> Result<Option<ResolvedProjection>>;

    /// Open once, resolve a fixed schema, and retain the sampling replay input.
    /// Format-specific validation runs before storage I/O and, when needed,
    /// again after inference. Empty inference produces no scan metadata.
    async fn resolve_scan(
        &self,
        storage: &dyn Accessor<Request = ByteReadRequest, Reader = dyn ByteReader>,
        request: &ReadRequest,
    ) -> Result<Option<ResolvedScan<Self>>> {
        let prepared = self.prepare_scan(request)?;
        let input = storage.open(ByteReadRequest::from(request)).await?;
        let Some(ResolvedFormat { format, input }) = self.resolve_schema(input).await? else {
            return Ok(None);
        };
        let projection = match prepared {
            Some(prepared) => prepared,
            None => format
                .prepare_scan(request)?
                .expect("schema inference returned a format without a schema"),
        };
        Ok(Some(ResolvedScan {
            format,
            input,
            metadata: RecordMetadata {
                schema: projection.schema,
                source: Some(request.object.clone()),
            },
        }))
    }

    async fn resolve_schema(
        &self,
        input: Box<dyn ByteReader>,
    ) -> Result<Option<ResolvedFormat<Self>>>;
}

/// Empty schema inference is a normal zero-column, zero-row scan.
pub(crate) fn empty_plan(
    request: open_arrow_access_core::ReadRequest,
) -> open_arrow_access_core::ScanPlan {
    use open_arrow_access_core::{OrderRequirement, RecordMetadata, ScanPlan, Schema};
    ScanPlan::new(
        RecordMetadata {
            schema: std::sync::Arc::new(Schema::empty()),
            source: Some(request.object),
        },
        vec![],
    )
    .with_streaming_discovery()
    .with_ordering(OrderRequirement::Reorderable)
}
