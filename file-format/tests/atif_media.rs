use arrow_array::{Array, cast::AsArray};
use open_arrow_access_core::{Accessor, AccessorExt, ErrorKind, ReadRequest};
use open_arrow_access_file_format::atif::{AtifAccessor, AtifFormat, AtifMediaLayer};
use open_arrow_access_test_support::MemoryAccessor;

const DOCUMENT: &str = r#"{
    "schema_version":"ATIF-v1.8","agent":{"name":"fixture","version":"1"},
    "steps":[
      {"step_id":1,"source":"user","message":[
        {"type":"text","text":"hello"},
        {"type":"image","source":{"media_type":"image/png","path":"../frame.png"}}
      ]},
      {"step_id":2,"source":"agent","message":"checking",
       "tool_calls":[{"tool_call_id":"a","function_name":"listen","arguments":{}}],
       "observation":{"results":[{"source_call_id":"a","content":[
         {"type":"audio","source":{"media_type":"audio/wav","path":"data:audio/wav;base64,AP8%3D","duration_sec":1.0}}
       ]}]}}
    ]
}"#;

fn input(document: &str) -> AtifAccessor<MemoryAccessor> {
    AtifAccessor::new(
        MemoryAccessor::new(document.as_bytes(), 19),
        AtifFormat::Json,
    )
}

#[tokio::test]
async fn embeds_message_and_observation_media_on_demand() {
    let media = MemoryAccessor::new(b"image", 2);
    let calls = media.observations.clone();
    let source = input(DOCUMENT).layer(AtifMediaLayer::new(media));
    let request = ReadRequest::new("gs://bucket/run/trajectory.json");
    let metadata = source.metadata(request.clone()).await.unwrap();
    let mut reader = source.open(request).await.unwrap();
    assert_eq!(reader.metadata().schema, metadata.schema);
    assert!(calls.requests.lock().unwrap().is_empty());

    let batch = reader.next().await.unwrap().unwrap();
    assert_eq!(batch.schema(), metadata.schema);
    assert_eq!(batch["raw_json"].as_string::<i32>().value(0), DOCUMENT);
    let steps = batch["steps"].as_list::<i32>().value(0);
    let steps = steps.as_struct();
    let message = steps["message"].as_list::<i32>().value(0);
    let message = message.as_struct();
    assert!(message["source"].is_null(0));
    assert_eq!(message["text"].as_binary::<i64>().value(0), b"hello");
    assert_eq!(
        message["source"].as_struct()["path"]
            .as_binary::<i64>()
            .value(1),
        b"image"
    );
    let results = steps["observation"].as_struct()["results"]
        .as_list::<i32>()
        .value(1);
    let content = results.as_struct()["content"].as_list::<i32>().value(0);
    let audio = content.as_struct()["source"].as_struct();
    assert_eq!(audio["path"].as_binary::<i64>().value(0), &[0, 255]);
    assert!(reader.next().await.unwrap().is_none());
    let requests = calls.requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].object.locator(), "gs://bucket/frame.png");
}

#[tokio::test]
async fn skips_unprojected_media_and_propagates_read_errors() {
    let media = MemoryAccessor::new(b"", 1).with_open_failure(ErrorKind::NotFound);
    let calls = media.observations.clone();
    let source = input(DOCUMENT).layer(AtifMediaLayer::new(media));
    let request = ReadRequest::new("run/trajectory.json");
    let mut reader = source
        .open(request.clone().with_projection(["raw_json"]))
        .await
        .unwrap();
    assert!(reader.next().await.unwrap().is_some());
    assert!(calls.requests.lock().unwrap().is_empty());
    let mut reader = source
        .open(request.with_projection(["steps"]))
        .await
        .unwrap();
    assert_eq!(reader.next().await.unwrap_err().kind(), ErrorKind::NotFound);
}

#[tokio::test]
async fn rejects_cross_origin_media_before_opening_storage() {
    for path in [
        "file:///local.png",
        "az://other/frame.png",
        "gs://bucket/frame.png",
        "//other/frame.png",
    ] {
        let media = MemoryAccessor::new(b"", 1);
        let calls = media.observations.clone();
        let source =
            input(&DOCUMENT.replace("../frame.png", path)).layer(AtifMediaLayer::new(media));
        let mut reader = source
            .open(ReadRequest::new("az://bucket/run.json"))
            .await
            .unwrap();
        assert_eq!(
            reader.next().await.unwrap_err().kind(),
            ErrorKind::PermissionDenied
        );
        assert!(calls.requests.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn local_documents_forward_media_locators_to_the_supplied_backend() {
    for (path, expected) in [
        ("frame.png", "run/frame.png"),
        ("az://container/image", "az://container/image"),
        ("custom://host/frame?sig=x", "custom://host/frame?sig=x"),
    ] {
        let media = MemoryAccessor::new(b"", 1);
        let calls = media.observations.clone();
        let source =
            input(&DOCUMENT.replace("../frame.png", path)).layer(AtifMediaLayer::new(media));
        let mut reader = source.open(ReadRequest::new("run/t.json")).await.unwrap();
        assert!(reader.next().await.unwrap().is_some());
        assert_eq!(calls.requests.lock().unwrap()[0].object.locator(), expected);
    }
}

#[tokio::test]
async fn keeps_media_order_across_jsonl_rows_and_decodes_inline_bytes() {
    let inline = DOCUMENT
        .replace("../frame.png", "data:image/png,%00%FF")
        .replace('\n', "");
    let external = DOCUMENT.replace('\n', "");
    let data = format!("{inline}\n{external}\n");
    let media = MemoryAccessor::new(b"second", 3);
    let calls = media.observations.clone();
    let source = AtifAccessor::new(
        MemoryAccessor::new(data.as_bytes(), 37),
        AtifFormat::JsonLines,
    )
    .layer(AtifMediaLayer::new(media));
    let mut reader = source
        .open(
            ReadRequest::new("abfss://container@account/run/t.jsonl")
                .with_batch_size(std::num::NonZeroUsize::new(2).unwrap())
                .with_projection(["raw_json", "steps"]),
        )
        .await
        .unwrap();
    let batch = reader.next().await.unwrap().unwrap();
    assert_eq!(batch.num_rows(), 2);
    for (row, expected) in [b"\x00\xff".as_slice(), b"second"].into_iter().enumerate() {
        let steps = batch["steps"].as_list::<i32>().value(row);
        let parts = steps.as_struct()["message"].as_list::<i32>().value(0);
        assert_eq!(
            parts.as_struct()["source"].as_struct()["path"]
                .as_binary::<i64>()
                .value(1),
            expected
        );
    }
    let requests = calls.requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0].object.locator(),
        "abfss://container@account/frame.png"
    );
}

#[tokio::test]
async fn signed_media_failures_keep_the_error_kind_without_exposing_the_query() {
    let media = MemoryAccessor::new(b"", 1).with_open_failure(ErrorKind::PermissionDenied);
    let document = DOCUMENT.replace("../frame.png", "https://example.org/image?sig=private");
    let source = input(&document).layer(AtifMediaLayer::new(media));
    let mut reader = source.open(ReadRequest::new("run.json")).await.unwrap();
    let error = reader.next().await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::PermissionDenied);
    assert!(!format!("{error:?}").contains("sig=private"));
}
