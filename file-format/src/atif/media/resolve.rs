use std::{path::Path, sync::Arc};

use base64::{Engine, engine::general_purpose::STANDARD};
use open_arrow_access_core::{
    ByteReadOptions, ByteReadRequest, Error, ErrorKind, ObjectRef, ReadRequest, Result, read_object,
};
use percent_encoding::percent_decode_str;
use url::Url;

use super::Storage;

#[derive(Clone)]
pub(super) struct Resolver {
    media: Arc<Storage>,
    document: ObjectRef,
    options: ByteReadOptions,
}

fn invalid(message: &'static str) -> Error {
    Error::new(ErrorKind::InvalidInput, "atif_media", message)
}

impl Resolver {
    pub(super) fn new(media: Arc<Storage>, request: &ReadRequest) -> Self {
        Self {
            media,
            document: request.object.clone(),
            options: request.byte_options,
        }
    }

    pub(super) async fn read(&self, reference: &str) -> Result<Vec<u8>> {
        if let Some(data) = reference.strip_prefix("data:") {
            let (header, body) = data
                .split_once(',')
                .ok_or_else(|| invalid("invalid media data URI"))?;
            let bytes = percent_decode_str(body).collect::<Vec<_>>();
            return if header.ends_with(";base64") {
                STANDARD
                    .decode(bytes)
                    .map_err(|_| invalid("invalid base64 media"))
            } else {
                Ok(bytes)
            };
        }
        let locator = resolve(self.document.locator(), reference)?;
        let request = ByteReadRequest::new(locator).with_options(self.options);
        let signed = request.object.locator().contains('?');
        read_object(self.media.as_ref(), request, "atif_media")
            .await
            .map_err(|error| {
                if signed {
                    // Backend diagnostics and their source chains can include signed URLs.
                    Error::new(
                        error.kind(),
                        "atif_media",
                        "failed to read media URL with query parameters",
                    )
                } else {
                    error
                }
            })
    }
}

fn resolve(document: &str, reference: &str) -> Result<String> {
    if let Ok(base) = Url::parse(document)
        && !base.cannot_be_a_base()
        && !Path::new(document).is_absolute()
    {
        let url = base
            .join(reference)
            .map_err(|_| invalid("invalid media URL"))?;
        // Opaque URL origins (e.g. object stores) need explicit authority checks.
        if url.scheme() != base.scheme()
            || url.host_str() != base.host_str()
            || url.port_or_known_default() != base.port_or_known_default()
            || url.username() != base.username()
            || url.password().is_some()
        {
            return Err(Error::new(
                ErrorKind::PermissionDenied,
                "atif_media",
                "media reference leaves the document origin",
            ));
        }
        return Ok(url.into());
    }
    let path = Path::new(reference);
    if path.is_absolute() || Url::parse(reference).is_ok() {
        return Ok(reference.to_owned());
    }
    let parent = Path::new(document).parent().unwrap_or(Path::new(""));
    parent
        .join(path)
        .into_os_string()
        .into_string()
        .map_err(|_| invalid("invalid media path"))
}
