use arrow_array::{Array, cast::AsArray, types::UInt64Type};
use open_arrow_access_core::{
    Accessor, AccessorExt, ErrorKind, ReadOptions, ReadRequest, RecordBatch, Result,
};
use open_arrow_access_decompression::{DecompressionLayer, gzip::Gzip};
use open_arrow_access_service::pmc::{PmcAccessor, schema};
use open_arrow_access_test_support::{MemoryAccessor, fixture};

const RAW: &str = include_str!("../../testdata/pmc/metadata.json");

async fn read(raw: &[u8], projection: Option<Vec<String>>) -> Result<RecordBatch> {
    let mut reader = PmcAccessor::with_default_decoder(MemoryAccessor::new(raw, 1))
        .open(ReadRequest::new("a.json").with_options(ReadOptions {
            projection,
            ..ReadOptions::default()
        }))
        .await?;
    reader
        .next()
        .await
        .map(|batch| batch.expect("one metadata row"))
}

#[tokio::test]
async fn maps_metadata_without_fetching_content() {
    let source = MemoryAccessor::new(RAW.as_bytes(), 1);
    let observed = source.observations.clone();
    let mut reader = PmcAccessor::with_default_decoder(source)
        .open(ReadRequest::new("a.json"))
        .await
        .unwrap();
    let batch = reader.next().await.unwrap().unwrap();
    assert_eq!(batch.schema(), schema());
    assert_eq!(
        schema()
            .field_with_name("content_url")
            .unwrap()
            .metadata()
            .get(open_arrow_access_core::BLOB_METADATA_KEY)
            .map(String::as_str),
        Some(open_arrow_access_core::BLOB_URI_VALUE)
    );
    assert_eq!(batch.num_rows(), 1);
    assert_eq!(batch["content_url"].to_data(), batch["pdf_url"].to_data());
    assert_eq!(batch.schema().fields().len(), 17);
    assert!(batch.schema().field_with_name("metadata").is_err());
    assert!(batch.schema().field_with_name("metadata_json").is_err());
    assert!(batch.schema().field_with_name("text").is_err());
    assert_eq!(batch["mid"].as_string::<i32>().value(0), "NIHMS123");
    for (field, expected) in [("pmcid", " pmc00123 "), ("license_code", "CC BY")] {
        assert_eq!(batch[field].as_string::<i32>().value(0), expected);
    }
    assert_eq!(
        batch["pmid"].as_primitive::<UInt64Type>().value(0),
        36537061
    );
    assert!(batch["is_pmc_openaccess"].as_boolean().value(0));
    assert_eq!(observed.requests.lock().unwrap().len(), 1);
    let batch = read(&fixture!("pmc", "metadata_only.json").await, None)
        .await
        .unwrap();
    assert!(batch["pdf_url"].is_null(0));
    assert!(batch["pmid"].is_null(0));
    assert!(batch["text_url"].is_null(0));
    let batch = read(
        br#"{"pmcid":"PMC1","text_url":"s3://pmc-oa-opendata/PMC1.1/article%20name.txt?md5=opaque"}"#,
        Some(vec!["text_url".into()]),
    ).await.unwrap();
    assert_eq!(batch.schema().field(0).name(), "text_url");
    assert_eq!(
        batch["text_url"].as_string::<i32>().value(0),
        "s3://pmc-oa-opendata/PMC1.1/article%20name.txt?md5=opaque"
    );
}

#[tokio::test]
async fn projection_preserves_order_and_zero_column_rows() {
    for names in [vec!["pdf_url".into(), "pmcid".into()], vec![]] {
        let batch = read(RAW.as_bytes(), Some(names.clone())).await.unwrap();
        assert_eq!(batch.num_rows(), 1);
        assert_eq!(
            batch
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().clone())
                .collect::<Vec<_>>(),
            names,
        );
    }
}

#[tokio::test]
async fn decoder_reuse_recovers_after_errors_and_preserves_previous_batches() {
    let expected = read(RAW.as_bytes(), None).await.unwrap();
    for invalid in [
        br#"{"pmcid":"PMC1","title":"unfinished"#.as_slice(),
        br#"{"pmcid":"PMC1","future_field":true}"#,
        br#"{"pmcid":"PMC1"} {"pmcid":"PMC2"}"#,
        br#"{"pmcid":"PMC1"} {"pmcid":"PMC2"} {"pmcid":"PMC3"}"#,
        br#"{"pmcid":"PMC1"} trailing"#,
        br#"{"pmcid":"PMC1","media_urls":[null]}"#,
        br#"{"pmcid":"PMC1","version":0}"#,
    ] {
        for projection in [None, Some(vec![])] {
            assert_eq!(
                read(invalid, projection).await.unwrap_err().kind(),
                ErrorKind::Decode
            );
            let actual = read(RAW.as_bytes(), None).await.unwrap();
            for (left, right) in actual.columns().iter().zip(expected.columns()) {
                assert_eq!(left.to_data(), right.to_data());
            }
        }
    }
    // A clean parser must also handle different document shapes and nulls.
    let other = read(br#"{"pmcid":"PMC2","media_urls":[],"pdf_url":null}"#, None)
        .await
        .unwrap();
    assert_eq!(other["pmcid"].as_string::<i32>().value(0), "PMC2");
    assert!(other["pdf_url"].is_null(0));
    assert_eq!(expected["pmcid"].as_string::<i32>().value(0), " pmc00123 ");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reused_decoders_keep_concurrent_formats_and_projections_independent() {
    use open_arrow_access_service::pmc::{PmcDecoder, PmcFormat};
    let mut tasks = tokio::task::JoinSet::new();
    for id in 1..=32 {
        tasks.spawn(async move {
            let (format, prefix) = match id % 3 {
                0 => (PmcFormat::Pdf, "pdf"),
                1 => (PmcFormat::Xml, "xml"),
                _ => (PmcFormat::Txt, "txt"),
            };
            let raw = format!(r#"{{"pmcid":"PMC{id}","pdf_url":"pdf-{id}","xml_url":"xml-{id}","text_url":"txt-{id}"}}"#);
            for _ in 0..8 {
                let source = PmcAccessor::new(MemoryAccessor::new(raw.as_bytes(), 1), PmcDecoder::new(format));
                let mut reader = source.open(ReadRequest::new("article.json").with_options(
                    ReadOptions::default().with_projection(["content_url", "pmcid"]),
                )).await.unwrap();
                let batch = reader.next().await.unwrap().unwrap();
                assert_eq!(batch["pmcid"].as_string::<i32>().value(0), format!("PMC{id}"));
                assert_eq!(batch["content_url"].as_string::<i32>().value(0), format!("{prefix}-{id}"));
                tokio::task::yield_now().await;
            }
        });
    }
    while let Some(result) = tasks.join_next().await {
        result.unwrap();
    }
}

#[tokio::test]
async fn unknown_metadata_fields_fail_instead_of_being_dropped() {
    let raw = br#"{"pmcid":"PMC1","future_field":{"a":1}}"#;
    for projection in [None, Some(vec!["pmcid".into()]), Some(vec![])] {
        assert_eq!(
            read(raw, projection).await.unwrap_err().kind(),
            ErrorKind::Decode
        );
    }
}

#[tokio::test]
async fn media_lists_preserve_null_empty_and_populated_values() {
    for (name, expected) in [
        ("media_null.json", None),
        ("media_empty.json", Some(0)),
        ("media_populated.json", Some(2)),
    ] {
        let raw = fixture!("pmc", name).await;
        let batch = read(&raw, None).await.unwrap();
        let urls = batch["media_urls"].as_list::<i32>();
        assert_eq!(urls.is_null(0), expected.is_none());
        if let Some(length) = expected {
            assert_eq!(urls.value_length(0), length);
        }
    }
}

#[tokio::test]
async fn validates_metadata_even_when_all_fields_are_projected_away() {
    for name in [
        "bad_empty.json",
        "bad_array.json",
        "bad_truncated.json",
        "bad_missing_pmcid.json",
        "bad_utf8.json",
        "bad_pmcid.json",
        "bad_duplicate_pmcid.json",
        "bad_zero_version.json",
        "bad_overflow_version.json",
        "bad_doi.json",
        "bad_manuscript.json",
        "bad_media.json",
    ] {
        let raw = fixture!("pmc", name).await;
        assert_eq!(
            read(&raw, Some(vec![])).await.unwrap_err().kind(),
            ErrorKind::Decode,
            "{name}"
        );
    }
}

#[tokio::test]
async fn reads_decoded_metadata_without_a_byte_limit() {
    let compressed = MemoryAccessor::new(include_bytes!("../../testdata/pmc/metadata.json.gz"), 1);
    let mut reader =
        PmcAccessor::with_default_decoder(compressed.layer(DecompressionLayer::new(Gzip)))
            .open(ReadRequest::new("a.json"))
            .await
            .unwrap();
    assert_eq!(reader.next().await.unwrap().unwrap().num_rows(), 1);
    let mut large = vec![b' '; 4 * 1024 * 1024 + 1];
    large.extend_from_slice(RAW.as_bytes());
    let mut reader = PmcAccessor::with_default_decoder(MemoryAccessor::new(&large, 64 * 1024))
        .open(ReadRequest::new("large.json"))
        .await
        .unwrap();
    assert_eq!(reader.next().await.unwrap().unwrap().num_rows(), 1);
}

#[tokio::test]
async fn duplicate_fields_use_the_final_value_and_preserve_empty_strings() {
    let batch = read(&fixture!("pmc", "duplicate_fields.json").await, None)
        .await
        .unwrap();
    assert_eq!(batch["pmid"].as_primitive::<UInt64Type>().value(0), 1);
    assert_eq!(batch["doi"].as_string::<i32>().value(0), "");
}

mod discovery {
    use super::*;
    use open_arrow_access_service::pmc::{BUCKET_URL, PmcDatasetAccessor, bucket_operator};
    use open_arrow_access_storage::OpenDalAccessor;

    #[tokio::test]
    async fn reads_only_metadata_from_release_or_subset() {
        let root = tempfile::tempdir().unwrap();
        let operator = open_arrow_access_test_support::fs_operator(root.path());
        for (path, contents) in [
            ("metadata/PMC1.json", r#"{"pmcid":"PMC1"}"#),
            ("metadata/subset/PMC2.json", r#"{"pmcid":"PMC2"}"#),
            ("metadata/article.pdf", "not JSON"),
        ] {
            operator.write(path, contents).await.unwrap();
        }
        let source = PmcDatasetAccessor::new(OpenDalAccessor::new(operator));
        for (path, expected) in [
            ("metadata/", vec!["PMC1", "PMC2"]),
            ("metadata/subset/", vec!["PMC2"]),
            ("metadata/PMC1.json", vec!["PMC1"]),
            ("empty/", vec![]),
        ] {
            let mut reader = source
                .open(ReadRequest::new(path).with_options(ReadOptions {
                    projection: Some(vec!["pmcid".into()]),
                    ..ReadOptions::default()
                }))
                .await
                .unwrap();
            let mut ids = Vec::new();
            while let Some(batch) = reader.next().await.unwrap() {
                assert_eq!(batch.num_columns(), 1);
                ids.push(batch["pmcid"].as_string::<i32>().value(0).to_owned());
            }
            ids.sort();
            assert_eq!(ids, expected);
        }
    }

    #[tokio::test]
    async fn public_operator_reads_bucket_root_without_signing() {
        use opendal::{Buffer, HttpBody, HttpTransport, HttpTransporter, OperationContext};
        struct Unsigned;
        impl HttpTransport for Unsigned {
            async fn fetch(
                &self,
                request: http::Request<Buffer>,
            ) -> opendal::Result<http::Response<HttpBody>> {
                assert_eq!(request.uri().host(), Some("s3.us-east-1.amazonaws.com"));
                assert_eq!(
                    request.uri().path(),
                    "/pmc-oa-opendata/PMC123.1/article.pdf"
                );
                assert!(!request.headers().contains_key("authorization"));
                assert!(!request.headers().contains_key("x-amz-security-token"));
                Ok(open_arrow_access_test_support::http::response(
                    http::StatusCode::OK,
                    "PDF",
                ))
            }
        }
        assert_eq!(BUCKET_URL, "s3://pmc-oa-opendata/");
        let operator = bucket_operator().unwrap().with_context(
            OperationContext::new().with_http_transport(HttpTransporter::new(Unsigned)),
        );
        assert_eq!(operator.info().root(), "/");
        assert_eq!(
            operator
                .read("PMC123.1/article.pdf")
                .await
                .unwrap()
                .to_bytes(),
            "PDF"
        );
    }
}

#[tokio::test]
async fn content_format_selects_one_url_without_fetching_or_falling_back() {
    use open_arrow_access_service::pmc::{PmcDatasetAccessor, PmcDecoder, PmcFormat};
    let raw = br#"{"pmcid":"PMC1","pdf_url":"s3://bucket/paper.pdf?md5=pdf","xml_url":"s3://bucket/paper.xml?md5=xml","text_url":"s3://bucket/paper.txt?md5=txt"}"#;
    for (format, expected) in [
        (PmcFormat::Pdf, "s3://bucket/paper.pdf?md5=pdf"),
        (PmcFormat::Xml, "s3://bucket/paper.xml?md5=xml"),
        (PmcFormat::Txt, "s3://bucket/paper.txt?md5=txt"),
    ] {
        assert_eq!(format.to_string().parse::<PmcFormat>().unwrap(), format);
        let storage = MemoryAccessor::new(raw, 1);
        let observed = storage.observations.clone();
        let mut direct = PmcAccessor::new(storage.clone(), PmcDecoder::new(format))
            .open(ReadRequest::new("metadata/a.json"))
            .await
            .unwrap();
        let batch = direct.next().await.unwrap().unwrap();
        assert_eq!(batch["content_url"].as_string::<i32>().value(0), expected);
        assert!(batch.schema().field_with_name("metadata").is_err());
        let mut dataset = PmcDatasetAccessor::new(storage)
            .with_format(format)
            .open(
                ReadRequest::new("metadata/a.json")
                    .with_options(ReadOptions::default().with_projection(["content_url"])),
            )
            .await
            .unwrap();
        let batch = dataset.next().await.unwrap().unwrap();
        assert_eq!(batch["content_url"].as_string::<i32>().value(0), expected);
        assert_eq!(observed.requests.lock().unwrap().len(), 2);
    }
    let batch = read(
        br#"{"pmcid":"PMC1","xml_url":"s3://bucket/paper.xml"}"#,
        None,
    )
    .await
    .unwrap();
    assert!(batch["content_url"].is_null(0)); // Default PDF never falls back to XML.
    assert!("html".parse::<PmcFormat>().is_err());
}
