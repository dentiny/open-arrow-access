#[cfg(any(
    feature = "filter",
    feature = "schema-evolution",
    feature = "coalesce-batches",
    feature = "column-sanitization",
    feature = "source-columns"
))]
use arrow_schema::ArrowError;
use open_arrow_access_core::{Error, ErrorKind};

#[cfg(feature = "filter")]
pub(crate) fn filter_plan_error(error: datafusion::error::DataFusionError) -> Error {
    Error::new(ErrorKind::InvalidInput, "plan_filter", error.to_string()).with_source(error)
}

#[cfg(feature = "filter")]
pub(crate) fn unsupported_cell_filter_type(field: &arrow_schema::Field) -> Error {
    filter_plan_error(datafusion::error::DataFusionError::Plan(format!(
        "cell filter target {:?} has unsupported type {}",
        field.name(),
        field.data_type(),
    )))
}

#[cfg(feature = "filter")]
pub(crate) fn filter_predicate_type(actual: &arrow_schema::DataType) -> ArrowError {
    ArrowError::ComputeError(format!(
        "filter predicate must return Boolean, got {actual}"
    ))
}

#[cfg(feature = "filter")]
pub(crate) fn filter_error(error: impl std::error::Error + Send + Sync + 'static) -> Error {
    Error::new(ErrorKind::Decode, "filter", error.to_string()).with_source(error)
}

#[cfg(feature = "filter")]
pub(crate) fn filter_schema_mismatch() -> Error {
    Error::new(
        ErrorKind::Decode,
        "filter",
        "source batch schema differs from the opened schema",
    )
}

#[cfg(feature = "coalesce-batches")]
pub(crate) fn coalesce_error(error: ArrowError) -> Error {
    Error::new(ErrorKind::Decode, "coalesce_batches", error.to_string()).with_source(error)
}

#[cfg(feature = "schema-evolution")]
fn column_error(
    kind: ErrorKind,
    operation: &'static str,
    column: &str,
    error: impl std::error::Error + Send + Sync + 'static,
) -> Error {
    Error::new(kind, operation, format!("column {column:?}: {error}")).with_source(error)
}

#[cfg(feature = "schema-evolution")]
pub(crate) fn evolution_config_error(column: &str, error: ArrowError) -> Error {
    column_error(
        ErrorKind::InvalidInput,
        "configure_schema_evolution",
        column,
        error,
    )
}

#[cfg(feature = "parallel-read")]
pub(crate) fn schema_error() -> Error {
    Error::new(
        ErrorKind::Decode,
        "parallel_read",
        "partition schema differs from scan schema",
    )
}

#[cfg(feature = "parallel-read")]
pub(crate) fn partition_task_error(error: tokio::task::JoinError) -> Error {
    Error::new(
        ErrorKind::Decode,
        "parallel_read",
        format!("partition task failed: {error}"),
    )
}

#[cfg(feature = "sampling")]
pub(crate) fn invalid_probability() -> Error {
    Error::new(
        ErrorKind::InvalidInput,
        "sample",
        "sampling probability must be finite and between 0 and 1",
    )
}

#[cfg(feature = "parallel-read")]
pub(crate) fn invalid_emission() -> Error {
    Error::new(
        ErrorKind::InvalidInput,
        "unordered_emission",
        "source requires global record order",
    )
}

#[cfg(feature = "parallel-read")]
pub(crate) fn conflicting_parallel_settings() -> Error {
    Error::new(
        ErrorKind::InvalidInput,
        "parallel_read",
        "conflicting parallel read settings on one scan",
    )
}

#[cfg(feature = "schema-evolution")]
pub(crate) fn extension_cast(field: &arrow_schema::Field) -> Error {
    Error::new(
        ErrorKind::Unsupported,
        "plan_cast",
        format!(
            "column {:?}: casts involving extension fields are unsupported",
            field.name()
        ),
    )
}

#[cfg(feature = "schema-evolution")]
pub(crate) fn unsupported_cast(
    field: &arrow_schema::Field,
    from: &arrow_schema::DataType,
    target: &arrow_schema::DataType,
) -> Error {
    column_error(
        ErrorKind::Unsupported,
        "plan_cast",
        field.name(),
        cannot_cast(from, target),
    )
}

#[cfg(any(feature = "filter", feature = "schema-evolution"))]
pub(crate) fn cannot_cast(
    from: &arrow_schema::DataType,
    target: &arrow_schema::DataType,
) -> ArrowError {
    ArrowError::CastError(format!("cannot cast {from} to {target}"))
}

#[cfg(feature = "sampling")]
pub(crate) fn sample_error(error: impl std::error::Error + Send + Sync + 'static) -> Error {
    Error::new(ErrorKind::Decode, "sample", error.to_string()).with_source(error)
}

#[cfg(feature = "schema-evolution")]
pub(crate) fn cast_error(
    name: &str,
    from: &arrow_schema::DataType,
    target: &arrow_schema::DataType,
    error: impl std::error::Error + Send + Sync + 'static,
) -> Error {
    Error::new(
        ErrorKind::Decode,
        "cast",
        format!("column {:?}: {} to {target}: {error}", name, from,),
    )
    .with_source(error)
}

#[cfg(feature = "schema-evolution")]
pub(crate) fn invalid_evolution_type(data_type: &arrow_schema::DataType) -> ArrowError {
    ArrowError::InvalidArgumentError(format!("invalid or unsupported column type {data_type}"))
}

#[cfg(any(feature = "filter", feature = "schema-evolution"))]
pub(crate) fn volatile_expression() -> datafusion::error::DataFusionError {
    datafusion::common::plan_datafusion_err!("volatile functions are not supported")
}

#[cfg(any(feature = "filter", feature = "schema-evolution"))]
pub(crate) fn non_row_expression() -> datafusion::error::DataFusionError {
    datafusion::common::plan_datafusion_err!("only row-level expressions are supported")
}

#[cfg(feature = "schema-evolution")]
pub(crate) fn invalid_evolution(message: &str) -> Error {
    Error::new(
        ErrorKind::InvalidInput,
        "configure_schema_evolution",
        message,
    )
}

#[cfg(feature = "schema-evolution")]
pub(crate) fn nested_path_too_short() -> Error {
    invalid_evolution("nested field path requires a column and at least one child")
}

#[cfg(feature = "schema-evolution")]
pub(crate) fn nested_extension_field(name: &str) -> Error {
    invalid_evolution(&format!(
        "cannot remove fields inside extension type {name:?}"
    ))
}

#[cfg(feature = "schema-evolution")]
pub(crate) fn nested_non_struct(name: &str) -> Error {
    invalid_evolution(&format!(
        "nested field path only traverses structs, got {name:?}"
    ))
}

#[cfg(feature = "schema-evolution")]
pub(crate) fn nested_field_not_unique(name: &str) -> Error {
    invalid_evolution(&format!(
        "nested field {name:?} must resolve to exactly one field"
    ))
}

#[cfg(feature = "schema-evolution")]
pub(crate) fn nullable_nested_extraction(name: &str) -> Error {
    invalid_evolution(&format!(
        "cannot extract union or run-end encoded field {name:?} through nullable structs"
    ))
}

#[cfg(feature = "schema-evolution")]
pub(crate) fn evolution_source(name: &str) -> Error {
    let error = ArrowError::SchemaError(format!("unknown field {name:?}"));
    Error::new(
        ErrorKind::InvalidInput,
        "plan_schema_evolution",
        error.to_string(),
    )
    .with_source(error)
}
#[cfg(feature = "schema-evolution")]
pub(crate) fn evolution_output_collision() -> Error {
    Error::new(
        ErrorKind::InvalidInput,
        "plan_schema_evolution",
        "evolved column names collide",
    )
}
#[cfg(feature = "schema-evolution")]
pub(crate) fn evolution_schema_mismatch() -> Error {
    Error::new(
        ErrorKind::Decode,
        "evolve_schema",
        "source batch schema differs from the opened schema",
    )
}
#[cfg(feature = "schema-evolution")]
pub(crate) fn invalid_added_column(name: &str, message: impl std::fmt::Display) -> Error {
    Error::new(
        ErrorKind::Decode,
        "evolve_schema",
        format!("added column {name:?}: {message}"),
    )
}
#[cfg(feature = "schema-evolution")]
pub(crate) fn evolution_plan_error(
    name: &str,
    source: datafusion::error::DataFusionError,
) -> Error {
    column_error(
        ErrorKind::InvalidInput,
        "plan_schema_evolution",
        name,
        source,
    )
}
#[cfg(feature = "schema-evolution")]
pub(crate) fn evolution_expression_error(
    name: &str,
    source: datafusion::error::DataFusionError,
) -> Error {
    invalid_added_column(name, &source).with_source(source)
}
#[cfg(feature = "schema-evolution")]
pub(crate) fn evolution_expression_type(
    name: &str,
    expected: &arrow_schema::DataType,
    actual: &arrow_schema::DataType,
) -> Error {
    Error::new(
        ErrorKind::InvalidInput,
        "plan_schema_evolution",
        format!("column {name:?}: expected type {expected}, expression returns {actual}"),
    )
}
#[cfg(feature = "schema-evolution")]
pub(crate) fn evolution_batch(source: ArrowError) -> Error {
    Error::new(ErrorKind::Decode, "evolve_schema", source.to_string()).with_source(source)
}

#[cfg(feature = "source-columns")]
pub(crate) fn source_column_name_conflict(name: &str) -> Error {
    Error::new(
        ErrorKind::InvalidInput,
        "source_columns",
        format!("conflicting output field {name:?}"),
    )
}
#[cfg(feature = "source-columns")]
pub(crate) fn source_positions_required() -> Error {
    Error::new(
        ErrorKind::Unsupported,
        "source_columns",
        "source offsets require a positioned record reader",
    )
}
#[cfg(feature = "source-columns")]
pub(crate) fn source_object_required() -> Error {
    Error::new(
        ErrorKind::Unsupported,
        "source_columns",
        "source object locator is unavailable",
    )
}
#[cfg(feature = "source-columns")]
pub(crate) fn source_schema_mismatch() -> Error {
    Error::new(
        ErrorKind::Decode,
        "source_columns",
        "source batch schema differs from the opened schema",
    )
}
#[cfg(feature = "source-columns")]
pub(crate) fn source_column_batch_error(error: ArrowError) -> Error {
    Error::new(ErrorKind::Decode, "source_columns", error.to_string()).with_source(error)
}
#[cfg(feature = "source-positions")]
pub(crate) fn raw_source_bytes_required(object: &open_arrow_access_core::ObjectRef) -> Error {
    Error::new(
        ErrorKind::Unsupported,
        "source_columns",
        "SourcePositionLayer requires raw stored bytes; install it before any decoder",
    )
    .with_object(Some(object))
}
#[cfg(feature = "source-positions")]
pub(crate) fn empty_compressed_source() -> Error {
    Error::new(
        ErrorKind::Decode,
        "source_positions",
        "empty compressed input",
    )
}
#[cfg(feature = "source-positions")]
pub(crate) fn source_frame_decode_error(error: std::io::Error) -> Error {
    Error::new(
        ErrorKind::from_source(&error).unwrap_or(ErrorKind::Decode),
        "source_positions",
        "frame decoding failed",
    )
    .with_source(error)
}

#[cfg(feature = "prefetch")]
pub(crate) fn prefetch_runtime_error(error: tokio::runtime::TryCurrentError) -> Error {
    Error::new(
        ErrorKind::InvalidInput,
        "prefetch",
        "prefetch requires a Tokio runtime",
    )
    .with_source(error)
}

#[cfg(feature = "prefetch")]
pub(crate) fn prefetch_task_error(error: tokio::task::JoinError) -> Error {
    Error::new(
        ErrorKind::Internal,
        "prefetch",
        format!("prefetch task failed: {error}"),
    )
    .with_source(error)
}

#[cfg(feature = "column-sanitization")]
pub(crate) fn sanitization_replacement_unacceptable(replacement: char) -> Error {
    Error::new(
        ErrorKind::InvalidInput,
        "configure_column_sanitization",
        format!("replacement character {replacement:?} is in the unacceptable character set"),
    )
}

#[cfg(feature = "column-sanitization")]
pub(crate) fn sanitization_name_collision(name: &str) -> Error {
    Error::new(
        ErrorKind::InvalidInput,
        "plan_column_sanitization",
        format!("sanitized column name {name:?} collides"),
    )
}

#[cfg(feature = "column-sanitization")]
pub(crate) fn sanitization_schema_mismatch() -> Error {
    Error::new(
        ErrorKind::Decode,
        "sanitize_columns",
        "source batch schema differs from the opened schema",
    )
}

#[cfg(feature = "column-sanitization")]
pub(crate) fn sanitization_batch_error(error: ArrowError) -> Error {
    Error::new(ErrorKind::Decode, "sanitize_columns", error.to_string()).with_source(error)
}
