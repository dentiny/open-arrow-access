use std::{path::Path, sync::Arc};

use base64::{Engine, engine::general_purpose::STANDARD};
use open_arrow_access_core::{
    ByteReadOptions, ByteReadRequest, Error, ErrorKind, Result, read_object,
};
use percent_encoding::percent_decode_str;
use url::Url;

use super::Storage;

enum Base {
    Remote(Url),
    Directory(std::path::PathBuf),
}

pub(super) struct Resolver {
    media: Arc<Storage>,
    base: Base,
    options: ByteReadOptions,
}

fn invalid(message: &'static str) -> Error {
    Error::new(ErrorKind::InvalidInput, "atif_media", message)
}

impl Resolver {
    pub(super) fn new(media: Arc<Storage>, document: &str, options: ByteReadOptions) -> Self {
        let path = Path::new(document);
        let base = match Url::parse(document) {
            Ok(url) if !url.cannot_be_a_base() && !path.is_absolute() => Base::Remote(url),
            _ => Base::Directory(path.parent().unwrap_or(Path::new("")).to_owned()),
        };
        Self {
            media,
            base,
            options,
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
        let locator = self.resolve(reference)?;
        let signed = locator.contains('?');
        let request = ByteReadRequest::new(locator).with_options(self.options);
        let result = read_object(self.media.as_ref(), request, "atif_media").await;
        // Backend errors and their source chains may contain the entire signed URL.
        match result {
            Err(e) if signed => Err(Error::new(
                e.kind(),
                "atif_media",
                "failed to read media URL with query parameters",
            )),
            other => other,
        }
    }

    fn resolve(&self, reference: &str) -> Result<String> {
        let base = match &self.base {
            Base::Remote(url) => url,
            Base::Directory(parent) => {
                if Path::new(reference).is_absolute() || Url::parse(reference).is_ok() {
                    return Ok(reference.to_owned());
                }
                return parent
                    .join(reference)
                    .into_os_string()
                    .into_string()
                    .map_err(|_| invalid("invalid media path"));
            }
        };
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
        Ok(url.into())
    }
}
