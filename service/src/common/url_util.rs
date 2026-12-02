//! URL parsing, construction and component encoding shared by providers.
use super::{error, validation};
use open_arrow_access_core::Result;
use url::Url;

pub use crate::http_client::resolve_download_url;

/// Encode one provider path component, including slashes in opaque IDs/tokens.
pub fn segment(value: &str) -> Result<String> {
    let mut url = Url::parse("https://encode.invalid/").unwrap();
    url.path_segments_mut().unwrap().push(value);
    Ok(url.path()[1..].to_owned())
}

/// Encode slash-separated provider paths.
pub fn encode_path(value: &str) -> Result<String> {
    value
        .split('/')
        .map(segment)
        .collect::<Result<Vec<_>>>()
        .map(|parts| parts.join("/"))
}

/// Encode one logical filename component.
pub fn filename(value: &str) -> Result<String> {
    segment(value)
}

pub(super) fn provider_url(origin: &Url, path: &str, query: &[(&str, &str)]) -> Result<Url> {
    let mut url = origin.join(path).map_err(error::provider_path)?;
    validation::same_origin(origin, &url)?;
    if !query.is_empty() {
        url.query_pairs_mut().extend_pairs(query.iter().copied());
    }
    Ok(url)
}
