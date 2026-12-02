use std::num::NonZeroUsize;

use arrow_array::{
    Array,
    cast::AsArray,
    types::{Date32Type, Int32Type, UInt64Type},
};
use open_arrow_access_core::{Accessor, ByteReadOptions, ErrorKind, ReadOptions, ReadRequest};
use open_arrow_access_service::gutenberg::{GutenbergAccessor, schema};
use open_arrow_access_test_support::{MemoryAccessor, fixture};

fn request() -> ReadRequest {
    ReadRequest::new("book.rdf")
}

mod file_concurrency {
    use super::*;
    use open_arrow_access_core::{
        ByteMetadata, ByteReadRequest, ByteReader, Bytes, Capability, Result, StreamReader,
        async_trait,
    };
    use open_arrow_access_service::gutenberg::{GutenbergBookDecoder, GutenbergBooks};
    use std::sync::{Arc, Mutex};

    #[derive(Default)]
    struct Observations {
        active: usize,
        peak: usize,
        completed: Vec<String>,
    }

    struct Files(Arc<Mutex<Observations>>);
    struct InFlight(Arc<Mutex<Observations>>);

    impl Drop for InFlight {
        fn drop(&mut self) {
            self.0.lock().unwrap().active -= 1;
        }
    }

    #[async_trait]
    impl Accessor for Files {
        type Request = ByteReadRequest;
        type Reader = dyn ByteReader;

        fn capability(&self) -> Capability {
            MemoryAccessor::new(b"", 1).capability()
        }

        async fn open(&self, request: ByteReadRequest) -> Result<Box<dyn ByteReader>> {
            let uri = request.object.locator().to_owned();
            {
                let mut observed = self.0.lock().unwrap();
                observed.active += 1;
                observed.peak = observed.peak.max(observed.active);
            }
            let in_flight = InFlight(self.0.clone());
            let stream = futures::stream::once(async move {
                let in_flight = in_flight;
                // Deliberately complete ZIP before TXT without wall-clock sleeps.
                for _ in 0..if uri.ends_with(".zip") { 1 } else { 6 } {
                    tokio::task::yield_now().await;
                }
                in_flight.0.lock().unwrap().completed.push(uri.clone());
                Ok(Bytes::from(uri))
            });
            Ok(Box::new(StreamReader::bytes(
                stream,
                ByteMetadata {
                    source: Some(request.object),
                    ..Default::default()
                },
            )))
        }
    }

    #[rstest::rstest]
    #[tokio::test]
    async fn bounded_reads_keep_original_order_and_duplicates(#[values(1, 2, 4)] limit: usize) {
        let raw = fixture!("gutenberg", "book.rdf").await;
        let observed = Arc::new(Mutex::new(Observations::default()));
        let mut decoder = GutenbergBookDecoder::new(Files(observed.clone()));
        // Exercise the default sequential behavior as well as explicit limits.
        if limit != 1 {
            decoder = decoder.with_file_concurrency(NonZeroUsize::new(limit).unwrap());
        }
        let books = GutenbergBooks::new(MemoryAccessor::new(&raw, 17), decoder);
        let mut reader = books.open(request()).await.unwrap();
        assert_eq!(observed.lock().unwrap().active, 0);
        let batch = reader.next().await.unwrap().unwrap();
        assert_eq!(batch["raw_rdf"].as_binary::<i64>().value(0), raw);
        assert!(
            !batch
                .schema()
                .field_with_name("raw_rdf")
                .unwrap()
                .metadata()
                .contains_key(open_arrow_access_core::BLOB_METADATA_KEY)
        );
        let files = batch["files"].as_list::<i32>().value(0);
        let entries = files.as_struct();
        assert!(
            !entries
                .fields()
                .find("data")
                .unwrap()
                .1
                .metadata()
                .contains_key(open_arrow_access_core::BLOB_METADATA_KEY)
        );
        let uris = [
            "https://example.invalid/42.txt",
            "https://example.invalid/42.zip",
            "https://example.invalid/42.txt",
        ];
        assert_eq!(entries.len(), uris.len());
        for (index, uri) in uris.iter().enumerate() {
            assert_eq!(entries["uri"].as_string::<i32>().value(index), *uri);
            assert_eq!(
                entries["data"].as_binary::<i64>().value(index),
                uri.as_bytes()
            );
        }
        let observed = observed.lock().unwrap();
        assert_eq!(observed.peak, limit.min(3));
        assert_eq!(observed.active, 0);
        let completed = &observed.completed;
        assert_eq!(completed.len(), 3);
        assert_eq!(completed[0], uris[if limit == 1 { 0 } else { 1 }]);
    }

    #[tokio::test]
    async fn dropping_pending_book_drops_all_file_readers() {
        let raw = fixture!("gutenberg", "book.rdf").await;
        let observed = Arc::new(Mutex::new(Observations::default()));
        let books = GutenbergBooks::new(
            MemoryAccessor::new(&raw, 17),
            GutenbergBookDecoder::new(Files(observed.clone()))
                .with_file_concurrency(NonZeroUsize::new(2).unwrap()),
        );
        let mut reader = books.open(request()).await.unwrap();
        let mut reading = Box::pin(reader.next());
        assert!(futures::poll!(reading.as_mut()).is_pending());
        assert_eq!(observed.lock().unwrap().active, 2);
        drop(reading);
        drop(reader);
        assert_eq!(observed.lock().unwrap().active, 0);
    }
}

#[tokio::test]
async fn retains_conflicting_file_declarations_in_metadata_and_books() {
    use open_arrow_access_service::gutenberg::{GutenbergBookDecoder, GutenbergBooks};
    let raw = fixture!("gutenberg", "repeated_file_properties.rdf").await;
    let mut metadata = GutenbergAccessor::with_default_decoder(MemoryAccessor::new(&raw, 17))
        .open(request())
        .await
        .unwrap();
    let batch = metadata.next().await.unwrap().unwrap();
    let files = batch["files"].as_list::<i32>().value(0);
    let files = files.as_struct();
    assert!(files.column_by_name("extent").is_none());
    assert!(files.column_by_name("modified").is_none());
    let extents = files["extent_values"].as_list::<i32>().value(0);
    assert_eq!(
        extents.as_primitive::<UInt64Type>().values().as_ref(),
        &[402223, 402145]
    );
    let modified = files["modified_values"].as_list::<i32>().value(0);
    assert_eq!(
        modified.as_string::<i32>().value(0),
        "2024-11-05T04:46:05.484723"
    );
    assert_eq!(
        modified.as_string::<i32>().value(1),
        "2023-10-05T05:40:29.012693"
    );
    assert!(files["extent_values"].as_list::<i32>().value(1).is_empty());
    let books = GutenbergBooks::new(
        MemoryAccessor::new(&raw, 17),
        GutenbergBookDecoder::new(MemoryAccessor::new(b"payload", 2)),
    );
    let mut reader = books.open(request()).await.unwrap();
    let book = reader.next().await.unwrap().unwrap();
    assert_eq!(book["raw_rdf"].as_binary::<i64>().value(0), raw);
    let contents = book["files"].as_list::<i32>().value(0);
    assert_eq!(
        contents.as_struct()["data"].as_binary::<i64>().value(0),
        b"payload"
    );
    assert_eq!(
        contents.as_struct()["extent_values"]
            .as_list::<i32>()
            .value(0)
            .as_ref(),
        extents.as_ref()
    );
}

#[tokio::test]
async fn retains_duplicate_list_values_and_validates_every_numeric_declaration() {
    let raw = String::from_utf8(fixture!("gutenberg", "book.rdf").await).unwrap();
    let agreed = raw.replace(
        "<d:extent>7</d:extent>",
        "<d:extent>7</d:extent><d:extent>7</d:extent>",
    );
    let mut reader =
        GutenbergAccessor::with_default_decoder(MemoryAccessor::new(agreed.as_bytes(), 17))
            .open(request())
            .await
            .unwrap();
    let batch = reader.next().await.unwrap().unwrap();
    let files = batch["files"].as_list::<i32>().value(0);
    assert_eq!(
        files.as_struct()["extent_values"]
            .as_list::<i32>()
            .value(0)
            .as_primitive::<UInt64Type>()
            .values()
            .as_ref(),
        &[7, 7]
    );
    let bad = raw.replace(
        "<d:extent>7</d:extent>",
        "<d:extent>7</d:extent><d:extent>invalid</d:extent>",
    );
    let mut reader =
        GutenbergAccessor::with_default_decoder(MemoryAccessor::new(bad.as_bytes(), 17))
            .open(request().with_options(ReadOptions {
                projection: Some(vec!["title".into()]),
                ..Default::default()
            }))
            .await
            .unwrap();
    assert_eq!(reader.next().await.unwrap_err().kind(), ErrorKind::Decode);
}

#[tokio::test]
async fn keeps_mapped_book_and_file_metadata_in_rdf_order() {
    let accessor = GutenbergAccessor::with_default_decoder(MemoryAccessor::new(
        &fixture!("gutenberg", "book.rdf").await,
        17,
    ));
    let mut reader = accessor.open(request()).await.unwrap();
    assert_eq!(reader.metadata().schema, schema());
    assert_eq!(reader.metadata().schema.fields().len(), 9);
    assert!(!accessor.capability().list);
    let batch = reader.next().await.unwrap().unwrap();
    assert_eq!(batch.num_rows(), 1);
    assert_eq!(batch["ebook_id"].as_primitive::<UInt64Type>().value(0), 42);
    assert_eq!(batch["title"].as_string::<i64>().value(0), "A & B");
    assert_eq!(batch["issued"].as_primitive::<Date32Type>().value(0), 1);
    let creators = batch["creator"].as_list::<i32>().value(0);
    let creators = creators.as_struct();
    assert_eq!(
        creators["birthdate"].as_primitive::<Int32Type>().value(0),
        -20
    );
    let files = batch["files"].as_list::<i32>().value(0);
    let files = files.as_struct();
    let uris = files["uri"].as_string::<i32>();
    assert_eq!(uris.value(0), "https://example.invalid/42.txt");
    assert_eq!(uris.value(1), "https://example.invalid/42.zip");
    assert_eq!(uris.len(), 3);
    assert_eq!(uris.value(2), uris.value(0));
    assert_eq!(files.num_columns(), 4);
    assert_eq!(files["format"].as_list::<i32>().value(0).len(), 1);
    assert!(reader.next().await.unwrap().is_none());
    assert!(reader.next().await.unwrap().is_none());
}

#[tokio::test]
async fn projection_reads_only_rdf_and_preserves_zero_column_rows() {
    for columns in [
        vec!["title".to_owned(), "ebook_id".to_owned()],
        vec!["files".to_owned()],
        vec![],
    ] {
        let bytes = MemoryAccessor::new(&fixture!("gutenberg", "book.rdf").await, 11);
        let observations = bytes.observations.clone();
        let accessor = GutenbergAccessor::with_default_decoder(bytes);
        let options = ByteReadOptions {
            io_concurrency: NonZeroUsize::new(2).unwrap(),
            ..Default::default()
        };
        let mut reader = accessor
            .open(
                request()
                    .with_options(ReadOptions {
                        projection: Some(columns.clone()),
                        ..Default::default()
                    })
                    .with_byte_options(options),
            )
            .await
            .unwrap();
        assert_eq!(
            reader
                .metadata()
                .schema
                .fields()
                .iter()
                .map(|field| field.name().clone())
                .collect::<Vec<_>>(),
            columns
        );
        let batch = reader.next().await.unwrap().unwrap();
        assert_eq!(batch.num_rows(), 1);
        assert_eq!(batch.num_columns(), columns.len());
        let requests = observations.requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].options, options);
    }
}

#[tokio::test]
async fn retains_creator_references_in_order_without_fetching_agents() {
    use open_arrow_access_service::gutenberg::{GutenbergBookDecoder, GutenbergBooks};
    let raw = String::from_utf8(fixture!("gutenberg", "book.rdf").await)
        .unwrap()
        .replace(
            "</d:creator>",
            "</d:creator><d:creator r:resource=\"2009/agents/2\"/><d:creator r:resource=\"2009/agents/2\"/>",
        );
    let payloads = MemoryAccessor::new(b"original", 4);
    let observed = payloads.observations.clone();
    let books = GutenbergBooks::new(
        MemoryAccessor::new(raw.as_bytes(), 17),
        GutenbergBookDecoder::new(payloads),
    );
    let mut reader = books.open(request()).await.unwrap();
    let batch = reader.next().await.unwrap().unwrap();
    let creators = batch["creator"].as_list::<i32>().value(0);
    let creators = creators.as_struct();
    assert_eq!(creators.len(), 3);
    assert_eq!(
        creators["name"].as_string::<i32>().value(0),
        "Example Author"
    );
    for index in [1, 2] {
        assert_eq!(
            creators["uri"].as_string::<i32>().value(index),
            "2009/agents/2"
        );
        assert!(creators["name"].is_null(index));
        assert!(creators["birthdate"].is_null(index));
        assert!(creators["deathdate"].is_null(index));
        assert!(creators["alias"].as_list::<i32>().value(index).is_empty());
    }
    assert_eq!(batch["raw_rdf"].as_binary::<i64>().value(0), raw.as_bytes());
    assert_eq!(observed.requests.lock().unwrap().len(), 3);
}

#[rstest::rstest]
#[case("<d:creator/>")]
#[case("<d:creator r:resource=\"\"/>")]
#[case("<d:creator r:resource=\"2009/agents/2\"><p:agent/></d:creator>")]
#[tokio::test]
async fn rejects_malformed_creator_references_under_projection(#[case] creator: &str) {
    let raw = String::from_utf8(fixture!("gutenberg", "book.rdf").await)
        .unwrap()
        .replace("</d:creator>", &format!("</d:creator>{creator}"));
    let accessor = GutenbergAccessor::with_default_decoder(MemoryAccessor::new(raw.as_bytes(), 17));
    let mut reader = accessor
        .open(request().with_projection(["ebook_id"]))
        .await
        .unwrap();
    assert_eq!(reader.next().await.unwrap_err().kind(), ErrorKind::Decode);
}

#[tokio::test]
async fn rejects_invalid_rdf_without_silently_dropping_rows() {
    for name in [
        "bad_ebook_id.rdf",
        "bad_date.rdf",
        "bad_file_uri.rdf",
        "bad_namespace.rdf",
        "bad_multiple_books.rdf",
    ] {
        let raw = fixture!("gutenberg", name).await;
        let accessor = GutenbergAccessor::with_default_decoder(MemoryAccessor::new(&raw, 19));
        let mut reader = accessor.open(request()).await.unwrap();
        assert_eq!(reader.next().await.unwrap_err().kind(), ErrorKind::Decode);
        assert!(reader.next().await.unwrap().is_none());
    }
}

#[tokio::test]
async fn keeps_metadata_only_books_with_missing_optional_fields() {
    let raw = fixture!("gutenberg", "metadata_only.rdf").await;
    let accessor = GutenbergAccessor::with_default_decoder(MemoryAccessor::new(&raw, 13));
    let mut reader = accessor.open(ReadRequest::new("book.rdf")).await.unwrap();
    let batch = reader.next().await.unwrap().unwrap();
    assert_eq!(batch.num_rows(), 1);
    assert!(batch["title"].is_null(0));
    assert!(batch["files"].as_list::<i32>().value(0).is_empty());
}

#[tokio::test]
async fn rdf_metadata_can_exceed_the_previous_size_limit() {
    let mut raw = fixture!("gutenberg", "book.rdf").await;
    raw.extend(std::iter::repeat_n(b' ', 4 * 1024 * 1024));
    let mut reader = GutenbergAccessor::with_default_decoder(MemoryAccessor::new(&raw, 64 * 1024))
        .open(request())
        .await
        .unwrap();
    assert_eq!(reader.next().await.unwrap().unwrap().num_rows(), 1);
}

// Files are opaque bytes: test binary/empty values and advertised URI/MIME
// retention rather than repeating the same reader test for each file extension.
#[tokio::test]
async fn books_keep_original_bytes_rdf_and_file_order() {
    use open_arrow_access_service::gutenberg::{GutenbergBookDecoder, GutenbergBooks, book_schema};
    let raw = String::from_utf8(fixture!("gutenberg", "book.rdf").await)
        .unwrap()
        .replace("application/zip", "application/x-future-format")
        .into_bytes();
    for payload in [b"\x00\xff\xfe".as_slice(), b""] {
        let rdf = MemoryAccessor::new(&raw, 17);
        let rdf_observed = rdf.observations.clone();
        let files = MemoryAccessor::new(payload, 2);
        let observed = files.observations.clone();
        let books = GutenbergBooks::new(rdf, GutenbergBookDecoder::new(files));
        let options = ByteReadOptions {
            io_concurrency: NonZeroUsize::new(2).unwrap(),
            ..Default::default()
        };
        let mut reader = open_arrow_access_test_support::assert_metadata_matches_open(
            &books,
            request().with_byte_options(options),
        )
        .await;
        assert_eq!(reader.metadata().schema, book_schema());
        assert!(rdf_observed.requests.lock().unwrap().is_empty());
        assert!(observed.requests.lock().unwrap().is_empty());
        let batch = reader.next().await.unwrap().unwrap();
        assert_eq!(batch["raw_rdf"].as_binary::<i64>().value(0), raw);
        let entries = batch["files"].as_list::<i32>().value(0);
        let entries = entries.as_struct();
        let requests = observed.requests.lock().unwrap().clone();
        let uris = [
            "https://example.invalid/42.txt",
            "https://example.invalid/42.zip",
            "https://example.invalid/42.txt",
        ];
        assert_eq!(entries.len(), uris.len());
        assert_eq!(requests.len(), uris.len());
        for (i, uri) in uris.into_iter().enumerate() {
            assert_eq!(entries["uri"].as_string::<i32>().value(i), uri);
            assert_eq!(entries["data"].as_binary::<i64>().value(i), payload);
            assert_eq!(requests[i].object.locator(), uri);
            assert_eq!(requests[i].options, options);
        }
        let formats = entries["format"].as_list::<i32>().value(1);
        assert_eq!(
            formats.as_string::<i32>().iter().collect::<Vec<_>>(),
            vec![Some("application/x-future-format"), Some("text/plain")]
        );
        assert_eq!(rdf_observed.requests.lock().unwrap()[0].options, options);
        assert!(reader.next().await.unwrap().is_none());
    }
}

#[tokio::test]
async fn books_skip_unselected_or_absent_files() {
    use open_arrow_access_service::gutenberg::{GutenbergBookDecoder, GutenbergBooks};
    for (fixture_name, projection) in [
        ("book.rdf", Some(vec!["raw_rdf".into(), "ebook_id".into()])),
        ("book.rdf", Some(vec![])),
        ("metadata_only.rdf", None),
    ] {
        let raw = fixture!("gutenberg", fixture_name).await;
        let files = MemoryAccessor::new(b"", 1).with_open_failure(ErrorKind::NotFound);
        let observed = files.observations.clone();
        let books = GutenbergBooks::new(
            MemoryAccessor::new(&raw, 17),
            GutenbergBookDecoder::new(files),
        );
        let options = ReadOptions {
            projection: projection.clone(),
            ..Default::default()
        };
        let mut reader = books.open(request().with_options(options)).await.unwrap();
        let batch = reader.next().await.unwrap().unwrap();
        assert_eq!(batch.num_rows(), 1);
        if let Some(columns) = projection {
            assert_eq!(
                batch
                    .schema()
                    .fields()
                    .iter()
                    .map(|f| f.name())
                    .collect::<Vec<_>>(),
                columns.iter().collect::<Vec<_>>()
            );
        } else {
            assert!(batch["files"].as_list::<i32>().value(0).is_empty());
        }
        assert!(observed.requests.lock().unwrap().is_empty());
    }
}

#[rstest::rstest]
#[tokio::test]
async fn books_propagate_payload_errors(#[values(1, 2, 4)] concurrency: usize) {
    use open_arrow_access_service::gutenberg::{GutenbergBookDecoder, GutenbergBooks};
    let raw = fixture!("gutenberg", "book.rdf").await;
    for (files, expected) in [
        (
            MemoryAccessor::new(b"", 1).with_open_failure(ErrorKind::NotFound),
            ErrorKind::NotFound,
        ),
        (
            MemoryAccessor::new(b"partial", 1).with_failure(2, ErrorKind::Io),
            ErrorKind::Io,
        ),
    ] {
        let books = GutenbergBooks::new(
            MemoryAccessor::new(&raw, 17),
            GutenbergBookDecoder::new(files)
                .with_file_concurrency(NonZeroUsize::new(concurrency).unwrap()),
        );
        let mut reader = books.open(request()).await.unwrap();
        assert_eq!(reader.next().await.unwrap_err().kind(), expected);
        assert!(reader.next().await.unwrap().is_none());
    }
}

#[tokio::test]
async fn books_validate_projection_before_io_and_rdf_before_files() {
    use open_arrow_access_service::gutenberg::{GutenbergBookDecoder, GutenbergBooks};
    let raw = fixture!("gutenberg", "bad_date.rdf").await;
    let rdf = MemoryAccessor::new(&raw, 17);
    let rdf_observed = rdf.observations.clone();
    let files = MemoryAccessor::new(b"content", 3);
    let files_observed = files.observations.clone();
    let books = GutenbergBooks::new(rdf, GutenbergBookDecoder::new(files));
    open_arrow_access_test_support::expect_err_kind(
        books.open(request().with_projection(["missing"])).await,
        ErrorKind::InvalidInput,
    );
    assert!(rdf_observed.requests.lock().unwrap().is_empty());
    let mut reader = books
        .open(request().with_projection(["ebook_id"]))
        .await
        .unwrap();
    assert_eq!(reader.next().await.unwrap_err().kind(), ErrorKind::Decode);
    assert!(files_observed.requests.lock().unwrap().is_empty());
}

#[rstest::rstest]
#[case("epub.images", "-images.epub")]
#[case("pdf.images", "-images.pdf")]
#[case("pdf.noimages", ".pdf")]
#[case("rst.gen", ".rst")]
#[tokio::test]
async fn mirror_books_keep_advertised_uris_and_payload_bytes(
    #[case] alias: &str,
    #[case] suffix: &str,
) {
    use open_arrow_access_service::gutenberg::{
        GutenbergBookDecoder, GutenbergBooks, GutenbergMirror,
    };
    let raw = String::from_utf8(fixture!("gutenberg", "book.rdf").await)
        .unwrap()
        .replace(
            "https://example.invalid/42.txt",
            "https://www.gutenberg.org/files/42/42-0.txt",
        )
        .replace(
            "https://example.invalid/42.zip",
            &format!("https://www.gutenberg.org/ebooks/42.{alias}"),
        );
    let files = MemoryAccessor::new(b"\x00\xfforiginal bytes", 3);
    let observed = files.observations.clone();
    let books = GutenbergBooks::new(
        MemoryAccessor::new(raw.as_bytes(), 17),
        GutenbergBookDecoder::new(GutenbergMirror::new(files, "snapshot/")),
    );
    let options = ByteReadOptions {
        io_concurrency: NonZeroUsize::new(2).unwrap(),
        ..Default::default()
    };
    let mut reader = books
        .open(request().with_byte_options(options))
        .await
        .unwrap();
    let batch = reader.next().await.unwrap().unwrap();
    assert_eq!(batch["raw_rdf"].as_binary::<i64>().value(0), raw.as_bytes());
    let files = batch["files"].as_list::<i32>().value(0);
    let files = files.as_struct();
    assert_eq!(
        files["uri"].as_string::<i32>().value(0),
        "https://www.gutenberg.org/files/42/42-0.txt"
    );
    assert_eq!(
        files["uri"].as_string::<i32>().value(1),
        format!("https://www.gutenberg.org/ebooks/42.{alias}")
    );
    for bytes in files["data"].as_binary::<i64>().iter().flatten() {
        assert_eq!(bytes, b"\x00\xfforiginal bytes");
    }
    let requests = observed.requests.lock().unwrap();
    let expected = [
        "snapshot/4/42/42-0.txt".to_owned(),
        format!("snapshot/cache/epub/42/pg42{suffix}"),
        "snapshot/4/42/42-0.txt".to_owned(),
    ];
    assert_eq!(requests.len(), expected.len());
    for (request, path) in requests.iter().zip(expected) {
        assert_eq!(request.object.locator(), path);
        assert_eq!(request.options, options);
    }
}

#[tokio::test]
async fn mirror_preserves_sequential_open_and_metadata_overrides() {
    use open_arrow_access_core::{
        ByteMetadata, ByteReadRequest, ByteReader, Capability, Error, Result, async_trait,
    };
    use open_arrow_access_service::gutenberg::GutenbergMirror;

    // Implements Accessor alone: mirror routing does not need backend discovery.
    struct SequentialOnly(MemoryAccessor);

    #[async_trait]
    impl Accessor for SequentialOnly {
        type Request = ByteReadRequest;
        type Reader = dyn ByteReader;

        fn capability(&self) -> Capability {
            self.0.capability()
        }

        async fn metadata(&self, request: ByteReadRequest) -> Result<ByteMetadata> {
            self.0.metadata(request).await
        }

        async fn inspect_metadata(&self, _: ByteReadRequest) -> Result<Option<ByteMetadata>> {
            Ok(None)
        }

        async fn open(&self, _: ByteReadRequest) -> Result<Box<dyn ByteReader>> {
            Err(Error::new(
                ErrorKind::Unsupported,
                "test",
                "use sequential open",
            ))
        }

        async fn open_sequential(&self, request: ByteReadRequest) -> Result<Box<dyn ByteReader>> {
            self.0.open(request).await
        }
    }

    let files = MemoryAccessor::new(b"bytes", 5)
        .with_ranges()
        .with_listing();
    let mirror = GutenbergMirror::new(SequentialOnly(files), "");
    let request = ByteReadRequest::new("https://www.gutenberg.org/cache/epub/42/pg42.txt");
    assert!(!mirror.capability().list);
    assert!(mirror.capability().read_with_range);
    let metadata = mirror.metadata(request.clone()).await.unwrap();
    assert_eq!(metadata.source.unwrap().locator(), "cache/epub/42/pg42.txt");
    assert!(
        mirror
            .inspect_metadata(request.clone())
            .await
            .unwrap()
            .is_none()
    );
    assert!(mirror.open(request.clone()).await.is_err());
    let mut reader = mirror.open_sequential(request).await.unwrap();
    assert_eq!(reader.next().await.unwrap().unwrap().as_ref(), b"bytes");
    assert_eq!(
        reader.metadata().source.as_ref().unwrap().locator(),
        "cache/epub/42/pg42.txt"
    );
}

#[rstest::rstest]
#[case("pg1225.txt", false)]
#[case("pg1225.txt.utf8", false)]
#[case("pg1225.txt.utf8", true)]
#[tokio::test]
async fn mirror_resolves_utf8_alias_without_changing_bytes(
    #[case] member: &str,
    #[case] known_length: bool,
    #[values(false, true)] sequential: bool,
) {
    use open_arrow_access_core::{BytePosition, ByteReadRequest};
    use open_arrow_access_service::gutenberg::GutenbergMirror;
    use open_arrow_access_storage::OpenDalAccessor;
    use open_arrow_access_test_support::temp_fs;

    let path = format!("mirror/cache/epub/1225/{member}");
    let payload = b"original UTF-8 bytes\n";
    let (_directory, operator) = temp_fs(&[(path.as_str(), payload)]);
    let mirror = GutenbergMirror::new(OpenDalAccessor::new(operator), "mirror/");
    let mut request = ByteReadRequest::new("https://www.gutenberg.org/ebooks/1225.txt.utf-8");
    let metadata = mirror.metadata(request.clone()).await.unwrap();
    assert_eq!(metadata.source.unwrap().locator(), path);
    if known_length {
        // Exercise lazy opens that skip stat and discover NotFound on next().
        // Metadata with a known-length hint need not check file existence.
        request.content_length = Some(payload.len() as u64);
    }
    let mut reader = if sequential {
        mirror.open_sequential(request).await.unwrap()
    } else {
        mirror.open(request).await.unwrap()
    };
    assert_eq!(reader.metadata().source.as_ref().unwrap().locator(), path);
    assert_eq!(reader.position(), Some(BytePosition::Stored(0)));
    assert_eq!(
        reader.read_range(0..8).await.unwrap().as_ref(),
        &payload[..8]
    );
    assert_eq!(reader.position(), Some(BytePosition::Stored(0)));
    let mut bytes = Vec::new();
    while let Some(chunk) = reader.next().await.unwrap() {
        bytes.extend_from_slice(&chunk);
    }
    assert_eq!(bytes, payload);
}

#[tokio::test]
async fn mirror_prefers_primary_utf8_alias_and_preserves_exact_missing_paths() {
    use open_arrow_access_core::ByteReadRequest;
    use open_arrow_access_service::gutenberg::GutenbergMirror;
    use open_arrow_access_storage::OpenDalAccessor;
    use open_arrow_access_test_support::temp_fs;

    let (_directory, operator) = temp_fs(&[
        ("cache/epub/42/pg42.txt", b"primary"),
        ("cache/epub/42/pg42.txt.utf8", b"alternate"),
        ("cache/epub/673/pg673.txt.utf8", b"alternate"),
    ]);
    let mirror = GutenbergMirror::new(OpenDalAccessor::new(operator), "");
    let mut reader = mirror
        .open(ByteReadRequest::new(
            "https://www.gutenberg.org/ebooks/42.txt.utf-8",
        ))
        .await
        .unwrap();
    assert_eq!(reader.next().await.unwrap().unwrap().as_ref(), b"primary");
    for uri in [
        "https://www.gutenberg.org/cache/epub/673/pg673.txt",
        "https://www.gutenberg.org/ebooks/999.txt.utf-8",
        "https://www.gutenberg.org/files/482/482-h.zip",
    ] {
        let error = match mirror.open(ByteReadRequest::new(uri)).await {
            Ok(_) => panic!("missing advertised file must remain an error: {uri}"),
            Err(error) => error,
        };
        assert_eq!(error.kind(), ErrorKind::NotFound);
    }
}

#[rstest::rstest]
#[case(ErrorKind::PermissionDenied)]
#[case(ErrorKind::Unavailable)]
#[tokio::test]
async fn mirror_does_not_fallback_on_other_errors(#[case] kind: ErrorKind) {
    use open_arrow_access_core::{
        ByteReadRequest, ByteReader, Capability, Error, Result, async_trait,
    };
    use open_arrow_access_service::gutenberg::GutenbergMirror;
    use std::sync::{Arc, Mutex};

    struct Failing {
        kind: ErrorKind,
        paths: Arc<Mutex<Vec<String>>>,
    }
    #[async_trait]
    impl Accessor for Failing {
        type Request = ByteReadRequest;
        type Reader = dyn ByteReader;
        fn capability(&self) -> Capability {
            Capability::default()
        }
        async fn open(&self, request: ByteReadRequest) -> Result<Box<dyn ByteReader>> {
            self.paths
                .lock()
                .unwrap()
                .push(request.object.locator().to_owned());
            Err(Error::new(self.kind, "test", "primary failure"))
        }
    }
    let paths = Arc::new(Mutex::new(Vec::new()));
    let mirror = GutenbergMirror::new(
        Failing {
            kind,
            paths: paths.clone(),
        },
        "",
    );
    let error = match mirror
        .open(ByteReadRequest::new(
            "https://www.gutenberg.org/ebooks/1225.txt.utf-8",
        ))
        .await
    {
        Ok(_) => panic!("primary failure must propagate"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), kind);
    assert_eq!(*paths.lock().unwrap(), ["cache/epub/1225/pg1225.txt"]);
}
