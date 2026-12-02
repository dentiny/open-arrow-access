use super::{error, validation};
use http::HeaderMap;
use open_arrow_access_core::Result;
use url::Url;

pub(crate) fn resolve_origin(value: &str, operation: &'static str) -> Result<Url> {
    let url = Url::parse(value).map_err(|_| error::invalid_origin(operation))?;
    validation::validate_origin(&url, operation)?;
    Ok(url)
}

/// Parse an absolute download URL without altering its signed query string.
pub fn resolve_download_url(value: &str) -> Result<Url> {
    let url = Url::parse(value).map_err(error::download_url)?;
    validation::download_url(&url)?;
    Ok(url)
}

pub(super) fn redirect(url: &Url, headers: &HeaderMap) -> Result<Url> {
    let location = headers
        .get("location")
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| error::download_policy("redirect lacks Location"))?;
    let next = resolve_download_url(url.join(location).map_err(error::redirect)?.as_str())?;
    validation::redirect(url, &next)?;
    Ok(next)
}
