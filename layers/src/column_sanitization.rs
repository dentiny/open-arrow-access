use std::{
    collections::{BTreeSet, HashSet},
    sync::Arc,
};

use arrow_array::{Array, ArrayRef, RecordBatch, make_array};
use arrow_schema::{ArrowError, DataType, Field, FieldRef, Fields, Schema, SchemaRef, UnionFields};
use open_arrow_access_core::{
    Accessor, Layer, ReadOptionsProvider, RecordCapability, RecordMetadata, RecordReader,
    ResolvedProjection, Result, ScanPlan, ScanPlanner, async_trait, map_record_reader,
    record_batch_with_rows,
};

use crate::validation;

/// Sanitize Arrow column names by replacing every character in an unacceptable
/// set with a replacement character.
///
/// Recursively sanitizes top-level columns and nested `Struct` / `Union` field
/// names (including inside lists, maps, dictionaries, and run-end encoded
/// arrays) while preserving metadata, nullability, and array buffers without
/// copying data. Sibling name collisions after sanitization fail before reading
/// batches. Caller projections use sanitized column names.
///
/// ```
/// use open_arrow_access_core::{Accessor, AccessorExt, ReadOptionsProvider, RecordReader, Result};
/// use open_arrow_access_layers::{ColumnSanitizationAccessor, ColumnSanitizationLayer};
///
/// fn sanitize<A>(source: A) -> Result<ColumnSanitizationAccessor<A>>
/// where
///     A: Accessor<Reader = dyn RecordReader>,
///     A::Request: ReadOptionsProvider,
/// {
///     let layer = ColumnSanitizationLayer::try_new([' ', '.', '-'], '_')?;
///     Ok(source.layer(layer))
/// }
/// ```
#[derive(Clone, Debug)]
pub struct ColumnSanitizationLayer {
    unacceptable: Arc<BTreeSet<char>>,
    replacement: char,
}

impl ColumnSanitizationLayer {
    /// Validate configuration without opening a source.
    ///
    /// Fails with [`open_arrow_access_core::ErrorKind::InvalidInput`] if
    /// `replacement` is itself in `unacceptable`. An empty `unacceptable` set
    /// passes the inner accessor through unchanged.
    pub fn try_new(
        unacceptable: impl IntoIterator<Item = char>,
        replacement: char,
    ) -> Result<Self> {
        let unacceptable: BTreeSet<char> = unacceptable.into_iter().collect();
        validation::validate_sanitization_replacement(&unacceptable, replacement)?;
        Ok(Self {
            unacceptable: Arc::new(unacceptable),
            replacement,
        })
    }

    /// Derive the sanitized output schema without opening or reading a source.
    pub fn transform_schema(&self, source: &SchemaRef) -> Result<SchemaRef> {
        if self.unacceptable.is_empty() {
            return Ok(Arc::clone(source));
        }
        sanitize_schema(self, source)
    }

    fn sanitize_name(&self, name: &str) -> String {
        // Fast path for already-clean names: copy once at the exact byte length
        // instead of growing a `String` while mapping characters.
        if !name.chars().any(|c| self.unacceptable.contains(&c)) {
            return name.to_owned();
        }
        name.chars()
            .map(|c| {
                if self.unacceptable.contains(&c) {
                    self.replacement
                } else {
                    c
                }
            })
            .collect()
    }
}

/// A record accessor decorated by [`ColumnSanitizationLayer`].
#[derive(Clone, Debug)]
pub struct ColumnSanitizationAccessor<A> {
    inner: A,
    config: ColumnSanitizationLayer,
}

impl<A> Layer<A> for ColumnSanitizationLayer
where
    A: Accessor<Reader = dyn RecordReader>,
    A::Request: ReadOptionsProvider,
{
    type Layered = ColumnSanitizationAccessor<A>;

    fn layer(&self, inner: A) -> Self::Layered {
        ColumnSanitizationAccessor {
            inner,
            config: self.clone(),
        }
    }
}

#[async_trait]
impl<A> Accessor for ColumnSanitizationAccessor<A>
where
    A: Accessor<Reader = dyn RecordReader>,
    A::Request: ReadOptionsProvider,
{
    type Request = A::Request;
    type Reader = dyn RecordReader;

    fn capability(&self) -> RecordCapability {
        self.inner.capability()
    }

    async fn metadata(&self, mut request: A::Request) -> Result<RecordMetadata> {
        if self.config.unacceptable.is_empty() {
            return self.inner.metadata(request).await;
        }
        let projection = request.read_options_mut().projection.take();
        let mut metadata = self.inner.metadata(request).await?;
        metadata.schema =
            SanitizationPlan::new(&self.config, metadata.schema, projection.as_deref())?
                .output
                .schema;
        Ok(metadata)
    }

    async fn inspect_metadata(&self, mut request: A::Request) -> Result<Option<RecordMetadata>> {
        if self.config.unacceptable.is_empty() {
            return self.inner.inspect_metadata(request).await;
        }
        let projection = request.read_options_mut().projection.take();
        self.inner
            .inspect_metadata(request)
            .await?
            .map(|mut metadata| {
                metadata.schema =
                    SanitizationPlan::new(&self.config, metadata.schema, projection.as_deref())?
                        .output
                        .schema;
                Ok(metadata)
            })
            .transpose()
    }

    async fn open(&self, mut request: A::Request) -> Result<Box<dyn RecordReader>> {
        if self.config.unacceptable.is_empty() {
            return self.inner.open(request).await;
        }
        let projection = request.read_options_mut().projection.take();
        let reader = self.inner.open(request).await?;
        Arc::new(SanitizationPlan::new(
            &self.config,
            reader.metadata().schema.clone(),
            projection.as_deref(),
        )?)
        .wrap(reader)
    }
}

#[async_trait]
impl<A> ScanPlanner for ColumnSanitizationAccessor<A>
where
    A: ScanPlanner,
    A::Request: ReadOptionsProvider,
{
    async fn plan_scan(&self, mut request: A::Request) -> Result<ScanPlan> {
        if self.config.unacceptable.is_empty() {
            return self.inner.plan_scan(request).await;
        }
        let projection = request.read_options_mut().projection.take();
        let scan = self.inner.plan_scan(request).await?;
        let plan = Arc::new(SanitizationPlan::new(
            &self.config,
            scan.metadata.schema.clone(),
            projection.as_deref(),
        )?);
        Ok(scan.map_readers(plan.output.schema.clone(), move |reader| plan.wrap(reader)))
    }
}

struct SanitizationPlan {
    source_schema: SchemaRef,
    output: ResolvedProjection,
}

impl SanitizationPlan {
    fn new(
        rule: &ColumnSanitizationLayer,
        source: SchemaRef,
        projection: Option<&[String]>,
    ) -> Result<Self> {
        let sanitized = sanitize_schema(rule, &source)?;
        let output = ResolvedProjection::resolve(&sanitized, projection)?;
        Ok(Self {
            source_schema: source,
            output,
        })
    }

    fn wrap(self: Arc<Self>, reader: Box<dyn RecordReader>) -> Result<Box<dyn RecordReader>> {
        validation::validate_sanitization_schema(&reader.metadata().schema, &self.source_schema)?;
        if self.output.indices.is_none() && self.source_schema == self.output.schema {
            return Ok(reader);
        }
        let capability = reader.capability();
        let schema = Arc::clone(&self.output.schema);
        Ok(Box::new(map_record_reader(
            reader,
            schema,
            capability,
            move |batch| self.apply(batch),
        )))
    }

    fn apply(&self, batch: RecordBatch) -> Result<RecordBatch> {
        validation::validate_sanitization_schema(batch.schema_ref(), &self.source_schema)?;
        let rows = batch.num_rows();
        let columns = self
            .output
            .schema
            .fields()
            .iter()
            .enumerate()
            .map(|(out_idx, field)| {
                let src_idx = self
                    .output
                    .indices
                    .as_ref()
                    .map_or(out_idx, |indices| indices[out_idx]);
                rewrite_array(batch.column(src_idx), field.data_type())
            })
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(crate::error::sanitization_batch_error)?;
        record_batch_with_rows(Arc::clone(&self.output.schema), columns, rows)
            .map_err(crate::error::sanitization_batch_error)
    }
}

fn sanitize_schema(rule: &ColumnSanitizationLayer, source: &SchemaRef) -> Result<SchemaRef> {
    let fields = sanitize_named_fields(rule, source.fields())?;
    Ok(Arc::new(Schema::new_with_metadata(
        fields,
        source.metadata().clone(),
    )))
}

fn sanitize_named_fields<'a>(
    rule: &ColumnSanitizationLayer,
    fields: impl IntoIterator<Item = &'a FieldRef>,
) -> Result<Vec<FieldRef>> {
    let mut seen = HashSet::new();
    fields
        .into_iter()
        .map(|field| {
            let sanitized = sanitize_field(rule, field, true)?;
            if !seen.insert(sanitized.name().clone()) {
                return Err(crate::error::sanitization_name_collision(sanitized.name()));
            }
            Ok(sanitized)
        })
        .collect()
}

fn sanitize_field(
    rule: &ColumnSanitizationLayer,
    field: &FieldRef,
    rename: bool,
) -> Result<FieldRef> {
    let new_name = if rename {
        rule.sanitize_name(field.name())
    } else {
        field.name().clone()
    };
    let new_type = sanitize_data_type(rule, field.data_type())?;
    if new_name == *field.name() && new_type == *field.data_type() {
        return Ok(Arc::clone(field));
    }
    Ok(Arc::new(
        Field::new(new_name, new_type, field.is_nullable())
            .with_metadata(field.metadata().clone()),
    ))
}

fn sanitize_data_type(rule: &ColumnSanitizationLayer, data_type: &DataType) -> Result<DataType> {
    Ok(match data_type {
        DataType::Struct(fields) => {
            DataType::Struct(Fields::from(sanitize_named_fields(rule, fields)?))
        }
        DataType::List(f) => DataType::List(sanitize_field(rule, f, false)?),
        DataType::LargeList(f) => DataType::LargeList(sanitize_field(rule, f, false)?),
        DataType::ListView(f) => DataType::ListView(sanitize_field(rule, f, false)?),
        DataType::LargeListView(f) => DataType::LargeListView(sanitize_field(rule, f, false)?),
        DataType::FixedSizeList(f, n) => {
            DataType::FixedSizeList(sanitize_field(rule, f, false)?, *n)
        }
        DataType::Map(entries, sorted) => {
            let DataType::Struct(kv) = entries.data_type() else {
                return Ok(data_type.clone());
            };
            let new_kv: Vec<_> = kv
                .iter()
                .map(|f| sanitize_field(rule, f, false))
                .collect::<Result<_>>()?;
            let new_entries = Arc::new(
                Field::new(
                    entries.name(),
                    DataType::Struct(Fields::from(new_kv)),
                    entries.is_nullable(),
                )
                .with_metadata(entries.metadata().clone()),
            );
            DataType::Map(new_entries, *sorted)
        }
        DataType::Dictionary(k, v) => {
            DataType::Dictionary(k.clone(), Box::new(sanitize_data_type(rule, v)?))
        }
        DataType::Union(fields, mode) => {
            let ids: Vec<_> = fields.iter().map(|(id, _)| id).collect();
            let sanitized = sanitize_named_fields(rule, fields.iter().map(|(_, f)| f))?;
            let union_fields = UnionFields::try_new(ids, sanitized)
                .map_err(crate::error::sanitization_batch_error)?;
            DataType::Union(union_fields, *mode)
        }
        DataType::RunEndEncoded(ends, vals) => {
            DataType::RunEndEncoded(Arc::clone(ends), sanitize_field(rule, vals, false)?)
        }
        _ => data_type.clone(),
    })
}

fn rewrite_array(array: &ArrayRef, target: &DataType) -> std::result::Result<ArrayRef, ArrowError> {
    if array.data_type() == target {
        return Ok(Arc::clone(array));
    }
    let data = array.to_data();
    let child_types: Vec<&DataType> = match target {
        DataType::Struct(fields) => fields.iter().map(|f| f.data_type()).collect(),
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::ListView(f)
        | DataType::LargeListView(f)
        | DataType::FixedSizeList(f, _)
        | DataType::Map(f, _) => vec![f.data_type()],
        DataType::Dictionary(_, val) => vec![val.as_ref()],
        DataType::Union(fields, _) => fields.iter().map(|(_, f)| f.data_type()).collect(),
        DataType::RunEndEncoded(ends, vals) => vec![ends.data_type(), vals.data_type()],
        _ => Vec::new(),
    };
    let children = data
        .child_data()
        .iter()
        .zip(child_types)
        .map(|(child, target)| Ok(rewrite_array(&make_array(child.clone()), target)?.into_data()))
        .collect::<std::result::Result<Vec<_>, ArrowError>>()?;
    Ok(make_array(
        data.into_builder()
            .data_type(target.clone())
            .child_data(children)
            .build()?,
    ))
}
