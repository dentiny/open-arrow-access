use std::{
    collections::{BTreeSet, HashSet},
    sync::Arc,
};

use arrow_array::{Array, ArrayRef, RecordBatch, make_array};
use arrow_schema::{ArrowError, DataType, Field, FieldRef, Fields, Schema, SchemaRef, UnionFields};
use open_arrow_access_core::{
    Accessor, Layer, PositionedRecordReader, ReadOptionsProvider, RecordCapability, RecordMetadata,
    RecordReader, ResolvedProjection, Result, ScanPlan, ScanPlanner, async_trait,
    map_positioned_reader, map_record_reader, record_batch_with_rows,
};

use crate::validation;

/// Sanitize Arrow column names by replacing every character in an unacceptable
/// set with a replacement character.
///
/// Top-level column names and nested `Struct` / `Union` field names (including
/// those inside lists, maps, dictionaries, and run-end encoded arrays) are
/// sanitized while preserving field nullability, field metadata, schema
/// metadata, and array buffers without copying data. Collisions among sibling
/// names after sanitization fail before reading batches.
///
/// Projection names passed to the decorated accessor use sanitized column
/// names. Supply [`Self::with_source_schema`] to push projections down to the
/// inner source without an unprojected open.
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
    source_schema: Option<SchemaRef>,
}

impl ColumnSanitizationLayer {
    /// Validate configuration without opening a source.
    ///
    /// Returns [`open_arrow_access_core::ErrorKind::InvalidInput`] if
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
            source_schema: None,
        })
    }

    /// Supply the complete source schema to push down caller projections
    /// without opening the inner source unprojected.
    pub fn with_source_schema(mut self, schema: SchemaRef) -> Self {
        self.source_schema = Some(schema);
        self
    }

    /// Return the configured unacceptable characters.
    pub fn unacceptable(&self) -> &BTreeSet<char> {
        &self.unacceptable
    }

    /// Return the configured replacement character.
    pub fn replacement(&self) -> char {
        self.replacement
    }

    /// Sanitize a single column or field name using this layer's character rules.
    pub fn sanitize_name(&self, name: &str) -> String {
        sanitize_name_with(&self.unacceptable, self.replacement, name)
    }

    /// Derive the sanitized output schema without opening or reading a source.
    pub fn transform_schema(&self, source: &SchemaRef) -> Result<SchemaRef> {
        if self.unacceptable.is_empty() {
            return Ok(source.clone());
        }
        Ok(sanitize_schema(&self.unacceptable, self.replacement, source)?.schema)
    }

    /// Wrap an opened reader with column sanitization based on its actual schema.
    pub fn wrap_reader(&self, reader: Box<dyn RecordReader>) -> Result<Box<dyn RecordReader>> {
        if self.unacceptable.is_empty() {
            return Ok(reader);
        }
        let plan = SanitizationPlan::new(
            &self.unacceptable,
            self.replacement,
            &reader.metadata().schema,
            None,
        )?;
        plan.wrap_reader(reader)
    }

    /// Apply the same row-preserving sanitization while carrying row coordinates.
    pub fn wrap_positioned_reader(
        &self,
        reader: Box<dyn PositionedRecordReader>,
    ) -> Result<Box<dyn PositionedRecordReader>> {
        if self.unacceptable.is_empty() {
            return Ok(reader);
        }
        let plan = SanitizationPlan::new(
            &self.unacceptable,
            self.replacement,
            &reader.metadata().schema,
            None,
        )?;
        plan.wrap_positioned_reader(reader)
    }
}

/// A record accessor decorated by [`ColumnSanitizationLayer`].
///
/// Implements [`ScanPlanner`] when the inner accessor does, sharing one
/// compiled sanitization plan across partitions.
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

impl<A> ColumnSanitizationAccessor<A>
where
    A: Accessor<Reader = dyn RecordReader>,
    A::Request: ReadOptionsProvider,
{
    fn prepare_request(
        &self,
        request: &mut A::Request,
    ) -> Result<(Option<Vec<String>>, Option<SanitizationPlan>)> {
        let output_projection = request.read_options().projection.clone();
        if let Some(source_schema) = &self.config.source_schema {
            let (plan, inner_projection) = SanitizationPlan::new_pushed_down(
                &self.config.unacceptable,
                self.config.replacement,
                source_schema,
                output_projection.as_deref(),
            )?;
            request.read_options_mut().projection = inner_projection;
            return Ok((output_projection, Some(plan)));
        }
        if output_projection.is_some() {
            request.read_options_mut().projection = None;
        }
        Ok((output_projection, None))
    }

    fn resolve_plan(
        &self,
        source_schema: &SchemaRef,
        output_projection: Option<&[String]>,
        planned: Option<SanitizationPlan>,
    ) -> Result<SanitizationPlan> {
        match planned {
            Some(plan) => {
                validation::validate_sanitization_schema(source_schema, &plan.source_schema)?;
                Ok(plan)
            }
            None => SanitizationPlan::new(
                &self.config.unacceptable,
                self.config.replacement,
                source_schema,
                output_projection,
            ),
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
        let (output_projection, planned) = self.prepare_request(&mut request)?;
        let mut metadata = self.inner.metadata(request).await?;
        let plan = self.resolve_plan(&metadata.schema, output_projection.as_deref(), planned)?;
        metadata.schema = plan.target_schema;
        Ok(metadata)
    }

    async fn inspect_metadata(&self, mut request: A::Request) -> Result<Option<RecordMetadata>> {
        if self.config.unacceptable.is_empty() {
            return self.inner.inspect_metadata(request).await;
        }
        let (output_projection, planned) = self.prepare_request(&mut request)?;
        self.inner
            .inspect_metadata(request)
            .await?
            .map(|mut metadata| {
                let plan =
                    self.resolve_plan(&metadata.schema, output_projection.as_deref(), planned)?;
                metadata.schema = plan.target_schema;
                Ok(metadata)
            })
            .transpose()
    }

    async fn open(&self, mut request: A::Request) -> Result<Box<dyn RecordReader>> {
        if self.config.unacceptable.is_empty() {
            return self.inner.open(request).await;
        }
        let (output_projection, planned) = self.prepare_request(&mut request)?;
        let reader = self.inner.open(request).await?;
        let plan = self.resolve_plan(
            &reader.metadata().schema,
            output_projection.as_deref(),
            planned,
        )?;
        plan.wrap_reader(reader)
    }

    async fn open_sequential(&self, mut request: A::Request) -> Result<Box<dyn RecordReader>> {
        if self.config.unacceptable.is_empty() {
            return self.inner.open_sequential(request).await;
        }
        let (output_projection, planned) = self.prepare_request(&mut request)?;
        let reader = self.inner.open_sequential(request).await?;
        let plan = self.resolve_plan(
            &reader.metadata().schema,
            output_projection.as_deref(),
            planned,
        )?;
        plan.wrap_reader(reader)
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
        let (output_projection, planned) = self.prepare_request(&mut request)?;
        let scan = self.inner.plan_scan(request).await?;
        let plan = Arc::new(self.resolve_plan(
            &scan.metadata.schema,
            output_projection.as_deref(),
            planned,
        )?);
        Ok(scan.map_readers(plan.target_schema.clone(), move |reader| {
            plan.wrap_shared_reader(reader)
        }))
    }
}

struct SanitizedSchema {
    schema: SchemaRef,
    column_types_changed: Vec<bool>,
    any_changed: bool,
}

struct SanitizationPlan {
    source_schema: SchemaRef,
    target_schema: SchemaRef,
    projection_indices: Option<Vec<usize>>,
    column_types_changed: Vec<bool>,
    needs_array_rewrite: bool,
    is_identity: bool,
}

impl SanitizationPlan {
    fn new(
        unacceptable: &BTreeSet<char>,
        replacement: char,
        source: &SchemaRef,
        projection: Option<&[String]>,
    ) -> Result<Self> {
        let sanitized = sanitize_schema(unacceptable, replacement, source)?;
        let resolved = ResolvedProjection::resolve(&sanitized.schema, projection)?;
        let column_types_changed: Vec<bool> = match &resolved.indices {
            Some(indices) => indices
                .iter()
                .map(|&index| sanitized.column_types_changed[index])
                .collect(),
            None => sanitized.column_types_changed,
        };
        let needs_array_rewrite = column_types_changed.iter().any(|&changed| changed);
        let is_identity = !sanitized.any_changed && resolved.indices.is_none();
        Ok(Self {
            source_schema: source.clone(),
            target_schema: resolved.schema,
            projection_indices: resolved.indices,
            column_types_changed,
            needs_array_rewrite,
            is_identity,
        })
    }

    fn new_pushed_down(
        unacceptable: &BTreeSet<char>,
        replacement: char,
        source: &SchemaRef,
        projection: Option<&[String]>,
    ) -> Result<(Self, Option<Vec<String>>)> {
        let sanitized = sanitize_schema(unacceptable, replacement, source)?;
        let resolved = ResolvedProjection::resolve(&sanitized.schema, projection)?;
        match resolved.indices {
            Some(indices) => {
                let inner_projection: Vec<String> = indices
                    .iter()
                    .map(|&index| source.field(index).name().clone())
                    .collect();
                let projected_source = Arc::new(
                    source
                        .project(&indices)
                        .map_err(crate::error::sanitization_batch_error)?,
                );
                let column_types_changed: Vec<bool> = indices
                    .iter()
                    .map(|&index| sanitized.column_types_changed[index])
                    .collect();
                let needs_array_rewrite = column_types_changed.iter().any(|&changed| changed);
                let is_identity = projected_source == resolved.schema;
                let plan = Self {
                    source_schema: projected_source,
                    target_schema: resolved.schema,
                    projection_indices: None,
                    column_types_changed,
                    needs_array_rewrite,
                    is_identity,
                };
                Ok((plan, Some(inner_projection)))
            }
            None => {
                let needs_array_rewrite = sanitized
                    .column_types_changed
                    .iter()
                    .any(|&changed| changed);
                let plan = Self {
                    source_schema: source.clone(),
                    target_schema: resolved.schema,
                    projection_indices: None,
                    column_types_changed: sanitized.column_types_changed,
                    needs_array_rewrite,
                    is_identity: !sanitized.any_changed,
                };
                Ok((plan, None))
            }
        }
    }

    fn wrap_reader(self, reader: Box<dyn RecordReader>) -> Result<Box<dyn RecordReader>> {
        validation::validate_sanitization_schema(&reader.metadata().schema, &self.source_schema)?;
        if self.is_identity {
            return Ok(reader);
        }
        let capability = reader.capability();
        let schema = Arc::clone(&self.target_schema);
        Ok(Box::new(map_record_reader(
            reader,
            schema,
            capability,
            move |batch| self.apply(batch),
        )))
    }

    fn wrap_shared_reader(
        self: Arc<Self>,
        reader: Box<dyn RecordReader>,
    ) -> Result<Box<dyn RecordReader>> {
        validation::validate_sanitization_schema(&reader.metadata().schema, &self.source_schema)?;
        if self.is_identity {
            return Ok(reader);
        }
        let capability = reader.capability();
        let schema = Arc::clone(&self.target_schema);
        Ok(Box::new(map_record_reader(
            reader,
            schema,
            capability,
            move |batch| self.apply(batch),
        )))
    }

    fn wrap_positioned_reader(
        self,
        reader: Box<dyn PositionedRecordReader>,
    ) -> Result<Box<dyn PositionedRecordReader>> {
        validation::validate_sanitization_schema(&reader.metadata().schema, &self.source_schema)?;
        if self.is_identity {
            return Ok(reader);
        }
        let capability = reader.capability();
        let schema = Arc::clone(&self.target_schema);
        Ok(Box::new(map_positioned_reader(
            reader,
            schema,
            capability,
            move |batch| self.apply(batch),
        )))
    }

    fn apply(&self, batch: RecordBatch) -> Result<RecordBatch> {
        validation::validate_sanitization_schema(batch.schema_ref(), &self.source_schema)?;
        let rows = batch.num_rows();
        if !self.needs_array_rewrite {
            let columns: Vec<ArrayRef> = match &self.projection_indices {
                Some(indices) => indices
                    .iter()
                    .map(|&index| Arc::clone(batch.column(index)))
                    .collect(),
                None => batch.columns().to_vec(),
            };
            return record_batch_with_rows(Arc::clone(&self.target_schema), columns, rows)
                .map_err(crate::error::sanitization_batch_error);
        }

        let mut columns = Vec::with_capacity(self.target_schema.fields().len());
        match &self.projection_indices {
            Some(indices) => {
                for (out_idx, &src_idx) in indices.iter().enumerate() {
                    let array = batch.column(src_idx);
                    if self.column_types_changed[out_idx] {
                        let target_type = self.target_schema.field(out_idx).data_type();
                        columns.push(
                            rewrite_array_type(array, target_type)
                                .map_err(crate::error::sanitization_batch_error)?,
                        );
                    } else {
                        columns.push(Arc::clone(array));
                    }
                }
            }
            None => {
                for (out_idx, array) in batch.columns().iter().enumerate() {
                    if self.column_types_changed[out_idx] {
                        let target_type = self.target_schema.field(out_idx).data_type();
                        columns.push(
                            rewrite_array_type(array, target_type)
                                .map_err(crate::error::sanitization_batch_error)?,
                        );
                    } else {
                        columns.push(Arc::clone(array));
                    }
                }
            }
        }
        record_batch_with_rows(Arc::clone(&self.target_schema), columns, rows)
            .map_err(crate::error::sanitization_batch_error)
    }
}

fn sanitize_name_with(unacceptable: &BTreeSet<char>, replacement: char, name: &str) -> String {
    if unacceptable.is_empty() || !name.chars().any(|c| unacceptable.contains(&c)) {
        return name.to_owned();
    }
    name.chars()
        .map(|c| {
            if unacceptable.contains(&c) {
                replacement
            } else {
                c
            }
        })
        .collect()
}

fn sanitize_schema(
    unacceptable: &BTreeSet<char>,
    replacement: char,
    source: &SchemaRef,
) -> Result<SanitizedSchema> {
    let mut seen = HashSet::with_capacity(source.fields().len());
    let mut fields = Vec::with_capacity(source.fields().len());
    let mut column_types_changed = Vec::with_capacity(source.fields().len());
    let mut any_changed = false;

    for field in source.fields() {
        let new_name = sanitize_name_with(unacceptable, replacement, field.name());
        if !seen.insert(new_name.clone()) {
            return Err(crate::error::sanitization_name_collision(&new_name));
        }
        let name_changed = new_name != *field.name();
        let (new_type, type_changed) =
            sanitize_data_type(unacceptable, replacement, field.data_type())?;
        any_changed |= name_changed || type_changed;
        column_types_changed.push(type_changed);
        if name_changed || type_changed {
            fields.push(Arc::new(
                Field::new(new_name, new_type, field.is_nullable())
                    .with_metadata(field.metadata().clone()),
            ));
        } else {
            fields.push(Arc::clone(field));
        }
    }

    let schema = if any_changed {
        Arc::new(Schema::new_with_metadata(fields, source.metadata().clone()))
    } else {
        Arc::clone(source)
    };
    Ok(SanitizedSchema {
        schema,
        column_types_changed,
        any_changed,
    })
}

fn sanitize_field_type_only(
    unacceptable: &BTreeSet<char>,
    replacement: char,
    field: &FieldRef,
) -> Result<(FieldRef, bool)> {
    let (new_type, changed) = sanitize_data_type(unacceptable, replacement, field.data_type())?;
    if !changed {
        return Ok((Arc::clone(field), false));
    }
    Ok((
        Arc::new(
            Field::new(field.name(), new_type, field.is_nullable())
                .with_metadata(field.metadata().clone()),
        ),
        true,
    ))
}

fn sanitize_data_type(
    unacceptable: &BTreeSet<char>,
    replacement: char,
    data_type: &DataType,
) -> Result<(DataType, bool)> {
    match data_type {
        DataType::Struct(fields) => {
            let mut seen = HashSet::with_capacity(fields.len());
            let mut new_fields = Vec::with_capacity(fields.len());
            let mut any_changed = false;
            for field in fields {
                let new_name = sanitize_name_with(unacceptable, replacement, field.name());
                if !seen.insert(new_name.clone()) {
                    return Err(crate::error::sanitization_name_collision(&new_name));
                }
                let name_changed = new_name != *field.name();
                let (new_type, type_changed) =
                    sanitize_data_type(unacceptable, replacement, field.data_type())?;
                any_changed |= name_changed || type_changed;
                if name_changed || type_changed {
                    new_fields.push(Arc::new(
                        Field::new(new_name, new_type, field.is_nullable())
                            .with_metadata(field.metadata().clone()),
                    ));
                } else {
                    new_fields.push(Arc::clone(field));
                }
            }
            if any_changed {
                Ok((DataType::Struct(Fields::from(new_fields)), true))
            } else {
                Ok((data_type.clone(), false))
            }
        }
        DataType::List(field) => {
            let (new_field, changed) = sanitize_field_type_only(unacceptable, replacement, field)?;
            Ok((
                if changed {
                    DataType::List(new_field)
                } else {
                    data_type.clone()
                },
                changed,
            ))
        }
        DataType::LargeList(field) => {
            let (new_field, changed) = sanitize_field_type_only(unacceptable, replacement, field)?;
            Ok((
                if changed {
                    DataType::LargeList(new_field)
                } else {
                    data_type.clone()
                },
                changed,
            ))
        }
        DataType::ListView(field) => {
            let (new_field, changed) = sanitize_field_type_only(unacceptable, replacement, field)?;
            Ok((
                if changed {
                    DataType::ListView(new_field)
                } else {
                    data_type.clone()
                },
                changed,
            ))
        }
        DataType::LargeListView(field) => {
            let (new_field, changed) = sanitize_field_type_only(unacceptable, replacement, field)?;
            Ok((
                if changed {
                    DataType::LargeListView(new_field)
                } else {
                    data_type.clone()
                },
                changed,
            ))
        }
        DataType::FixedSizeList(field, size) => {
            let (new_field, changed) = sanitize_field_type_only(unacceptable, replacement, field)?;
            Ok((
                if changed {
                    DataType::FixedSizeList(new_field, *size)
                } else {
                    data_type.clone()
                },
                changed,
            ))
        }
        DataType::Map(entries, sorted) => {
            let DataType::Struct(kv_fields) = entries.data_type() else {
                return Ok((data_type.clone(), false));
            };
            let mut new_kv = Vec::with_capacity(kv_fields.len());
            let mut any_changed = false;
            for field in kv_fields {
                let (new_field, changed) =
                    sanitize_field_type_only(unacceptable, replacement, field)?;
                any_changed |= changed;
                new_kv.push(new_field);
            }
            if !any_changed {
                return Ok((data_type.clone(), false));
            }
            let new_entries = Arc::new(
                Field::new(
                    entries.name(),
                    DataType::Struct(Fields::from(new_kv)),
                    entries.is_nullable(),
                )
                .with_metadata(entries.metadata().clone()),
            );
            Ok((DataType::Map(new_entries, *sorted), true))
        }
        DataType::Dictionary(key_type, value_type) => {
            let (new_value, changed) = sanitize_data_type(unacceptable, replacement, value_type)?;
            Ok((
                if changed {
                    DataType::Dictionary(key_type.clone(), Box::new(new_value))
                } else {
                    data_type.clone()
                },
                changed,
            ))
        }
        DataType::Union(fields, mode) => {
            let mut seen = HashSet::with_capacity(fields.len());
            let mut ids = Vec::with_capacity(fields.len());
            let mut new_fields = Vec::with_capacity(fields.len());
            let mut any_changed = false;
            for (type_id, field) in fields.iter() {
                let new_name = sanitize_name_with(unacceptable, replacement, field.name());
                if !seen.insert(new_name.clone()) {
                    return Err(crate::error::sanitization_name_collision(&new_name));
                }
                let name_changed = new_name != *field.name();
                let (new_type, type_changed) =
                    sanitize_data_type(unacceptable, replacement, field.data_type())?;
                any_changed |= name_changed || type_changed;
                ids.push(type_id);
                if name_changed || type_changed {
                    new_fields.push(Arc::new(
                        Field::new(new_name, new_type, field.is_nullable())
                            .with_metadata(field.metadata().clone()),
                    ));
                } else {
                    new_fields.push(Arc::clone(field));
                }
            }
            if !any_changed {
                return Ok((data_type.clone(), false));
            }
            let union_fields = UnionFields::try_new(ids, new_fields)
                .map_err(crate::error::sanitization_batch_error)?;
            Ok((DataType::Union(union_fields, *mode), true))
        }
        DataType::RunEndEncoded(run_ends, values) => {
            let (new_values, changed) =
                sanitize_field_type_only(unacceptable, replacement, values)?;
            Ok((
                if changed {
                    DataType::RunEndEncoded(Arc::clone(run_ends), new_values)
                } else {
                    data_type.clone()
                },
                changed,
            ))
        }
        _ => Ok((data_type.clone(), false)),
    }
}

fn rewrite_array_type(
    array: &ArrayRef,
    target_type: &DataType,
) -> std::result::Result<ArrayRef, ArrowError> {
    if array.data_type() == target_type {
        return Ok(Arc::clone(array));
    }
    let data = array.to_data();
    let child_types: Vec<&DataType> = match target_type {
        DataType::Struct(fields) => fields.iter().map(|field| field.data_type()).collect(),
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::FixedSizeList(field, _)
        | DataType::Map(field, _) => vec![field.data_type()],
        DataType::Dictionary(_, value_type) => vec![value_type.as_ref()],
        DataType::Union(fields, _) => fields.iter().map(|(_, field)| field.data_type()).collect(),
        DataType::RunEndEncoded(run_ends, values) => {
            vec![run_ends.data_type(), values.data_type()]
        }
        _ => Vec::new(),
    };
    let children = data
        .child_data()
        .iter()
        .zip(child_types)
        .map(|(child, child_type)| {
            let child_array = make_array(child.clone());
            Ok(rewrite_array_type(&child_array, child_type)?.into_data())
        })
        .collect::<std::result::Result<Vec<_>, ArrowError>>()?;
    Ok(make_array(
        data.into_builder()
            .data_type(target_type.clone())
            .child_data(children)
            .build()?,
    ))
}
