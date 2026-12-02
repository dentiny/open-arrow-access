use open_arrow_access_core::{Error, ErrorKind};

pub(super) const OP: &str = "provider_http";

pub(crate) fn invalid(message: &str) -> Error {
    Error::new(ErrorKind::InvalidInput, OP, message)
}
pub(crate) fn decode(message: &str) -> Error {
    Error::new(ErrorKind::Decode, OP, message)
}
pub(super) fn provider_path(error: url::ParseError) -> Error {
    invalid("invalid provider path").with_source(error)
}
pub(super) fn header_name(error: http::header::InvalidHeaderName) -> Error {
    invalid("invalid header name").with_source(error)
}
pub(super) fn header_value(error: http::header::InvalidHeaderValue) -> Error {
    invalid("invalid header value").with_source(error)
}
pub(crate) fn missing_field(field: &str) -> Error {
    decode(&format!("missing or invalid {field}"))
}

pub(crate) fn file_namespace(error: Error) -> Error {
    decode("invalid file namespace").with_source(error)
}

pub(crate) fn serialize_metadata(source: serde_json::Error) -> Error {
    decode("failed to serialize selected API records").with_source(source)
}

pub(crate) fn empty_page_selection() -> Error {
    Error::new(
        ErrorKind::InvalidInput,
        "plan_page_set",
        "empty page selection",
    )
}
