use std::{collections::HashMap, sync::Arc};

use arrow_array::{
    Array, ArrayRef, Int64Array, ListArray, MapArray, RecordBatch, StringArray, StructArray,
    UnionArray, cast::AsArray,
};
use arrow_buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field, Fields, Schema, UnionFields, UnionMode};
use open_arrow_access_core::{Accessor, AccessorExt, ErrorKind, ReadRequest};
use open_arrow_access_layers::ColumnSanitizationLayer;
use open_arrow_access_test_support::{
    MemoryRecordAccessor, assert_metadata_matches_open, expect_err_kind, record::field_names,
};

#[test]
fn rejects_replacement_in_unacceptable_set() {
    expect_err_kind(
        ColumnSanitizationLayer::try_new([' ', '_'], '_'),
        ErrorKind::InvalidInput,
    );
}

#[tokio::test]
async fn sanitizes_top_level_columns_and_passes_through_when_empty() {
    let schema = Arc::new(
        Schema::new(vec![
            Field::new("first name", DataType::Utf8, false)
                .with_metadata(HashMap::from([("k".into(), "v1".into())])),
            Field::new("价格（元）", DataType::Int64, true),
        ])
        .with_metadata(HashMap::from([("table".into(), "metrics".into())])),
    );
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(vec!["alice", "bob"])),
            Arc::new(Int64Array::from(vec![Some(10), None])),
        ],
    )
    .unwrap();

    let layer = ColumnSanitizationLayer::try_new([' ', '（', '）'], '_').unwrap();
    let accessor = MemoryRecordAccessor::new(vec![batch.clone()]).layer(layer);
    let mut reader = assert_metadata_matches_open(&accessor, ReadRequest::new("test")).await;
    let out = reader.next().await.unwrap().unwrap();

    assert_eq!(field_names(&out.schema()), vec!["first_name", "价格_元_"]);
    assert_eq!(out.schema().metadata().get("table"), Some(&"metrics".into()));
    assert_eq!(out.schema().field(0).metadata().get("k"), Some(&"v1".into()));
    assert!(!out.schema().field(0).is_nullable());
    assert!(out.schema().field(1).is_nullable());
    assert_eq!(
        out.column(0).as_string::<i32>().iter().collect::<Vec<_>>(),
        vec![Some("alice"), Some("bob")]
    );
    assert!(reader.next().await.unwrap().is_none());

    // Empty unacceptable set passes through unchanged.
    let noop = ColumnSanitizationLayer::try_new([], '_').unwrap();
    let mut reader = MemoryRecordAccessor::new(vec![batch.clone()])
        .layer(noop)
        .open(ReadRequest::new("test"))
        .await
        .unwrap();
    assert_eq!(reader.next().await.unwrap().unwrap(), batch);
}

#[tokio::test]
async fn rejects_top_level_and_nested_name_collisions() {
    let layer = ColumnSanitizationLayer::try_new(['.', '-'], '_').unwrap();

    let batch = RecordBatch::try_from_iter([
        ("a.b", Arc::new(Int64Array::from(vec![1])) as ArrayRef),
        ("a-b", Arc::new(Int64Array::from(vec![2])) as ArrayRef),
    ])
    .unwrap();
    let res = MemoryRecordAccessor::new(vec![batch])
        .layer(layer.clone())
        .open(ReadRequest::new("test"))
        .await;
    expect_err_kind(res, ErrorKind::InvalidInput);

    let nested = Arc::new(Schema::new(vec![Field::new(
        "s",
        DataType::Struct(Fields::from(vec![
            Field::new("x.y", DataType::Int64, false),
            Field::new("x-y", DataType::Int64, false),
        ])),
        false,
    )]));
    expect_err_kind(layer.transform_schema(&nested), ErrorKind::InvalidInput);
}

#[tokio::test]
async fn sanitizes_nested_fields_recursively() {
    let raw_fields = Fields::from(vec![
        Field::new("sub.a", DataType::Int64, false),
        Field::new("sub-b", DataType::Utf8, true),
    ]);
    let clean_fields = Fields::from(vec![
        Field::new("sub_a", DataType::Int64, false),
        Field::new("sub_b", DataType::Utf8, true),
    ]);
    let make_struct = |nums: Vec<i64>, strs: Vec<Option<&str>>, nulls: Option<NullBuffer>| {
        Arc::new(
            StructArray::try_new(
                raw_fields.clone(),
                vec![
                    Arc::new(Int64Array::from(nums)) as ArrayRef,
                    Arc::new(StringArray::from(strs)) as ArrayRef,
                ],
                nulls,
            )
            .unwrap(),
        )
    };

    let struct_arr = make_struct(
        vec![10, 20],
        vec![Some("x"), None],
        Some(NullBuffer::from(vec![true, false])),
    );
    let list_arr = Arc::new(
        ListArray::try_new(
            Arc::new(Field::new("item", DataType::Struct(raw_fields.clone()), true)),
            OffsetBuffer::new(ScalarBuffer::from(vec![0i32, 1, 2])),
            make_struct(vec![1, 2], vec![Some("a"), None], None),
            None,
        )
        .unwrap(),
    );
    let map_kv = Fields::from(vec![
        Field::new("key", DataType::Utf8, false),
        Field::new("value", DataType::Struct(raw_fields.clone()), true),
    ]);
    let map_entries = StructArray::try_new(
        map_kv.clone(),
        vec![
            Arc::new(StringArray::from(vec!["k1", "k2"])) as ArrayRef,
            make_struct(vec![3, 4], vec![Some("m1"), Some("m2")], None) as ArrayRef,
        ],
        None,
    )
    .unwrap();
    let map_arr = Arc::new(
        MapArray::try_new(
            Arc::new(Field::new("entries", DataType::Struct(map_kv), false)),
            OffsetBuffer::new(ScalarBuffer::from(vec![0i32, 1, 2])),
            map_entries,
            None,
            false,
        )
        .unwrap(),
    );
    let union_arr = Arc::new(
        UnionArray::try_new(
            UnionFields::try_new(
                vec![0, 1],
                vec![
                    Field::new("a.1", DataType::Int64, false),
                    Field::new("b-2", DataType::Utf8, false),
                ],
            )
            .unwrap(),
            ScalarBuffer::from(vec![0i8, 1i8]),
            None,
            vec![
                Arc::new(Int64Array::from(vec![5, 6])) as ArrayRef,
                Arc::new(StringArray::from(vec!["u", "v"])) as ArrayRef,
            ],
        )
        .unwrap(),
    );

    let batch = RecordBatch::try_from_iter([
        ("top.struct", struct_arr as ArrayRef),
        ("top-list", list_arr as ArrayRef),
        ("top/map", map_arr as ArrayRef),
        ("top:union", union_arr as ArrayRef),
    ])
    .unwrap();

    let layer = ColumnSanitizationLayer::try_new(['.', '-', '/', ':'], '_').unwrap();
    let mut reader = MemoryRecordAccessor::new(vec![batch])
        .layer(layer)
        .open(ReadRequest::new("test"))
        .await
        .unwrap();
    let out = reader.next().await.unwrap().unwrap();

    let expected_schema = Arc::new(Schema::new(vec![
        Field::new("top_struct", DataType::Struct(clean_fields.clone()), true),
        Field::new(
            "top_list",
            DataType::List(Arc::new(Field::new(
                "item",
                DataType::Struct(clean_fields.clone()),
                true,
            ))),
            false,
        ),
        Field::new(
            "top_map",
            DataType::Map(
                Arc::new(Field::new(
                    "entries",
                    DataType::Struct(Fields::from(vec![
                        Field::new("key", DataType::Utf8, false),
                        Field::new("value", DataType::Struct(clean_fields), true),
                    ])),
                    false,
                )),
                false,
            ),
            false,
        ),
        Field::new(
            "top_union",
            DataType::Union(
                UnionFields::try_new(
                    vec![0, 1],
                    vec![
                        Field::new("a_1", DataType::Int64, false),
                        Field::new("b_2", DataType::Utf8, false),
                    ],
                )
                .unwrap(),
                UnionMode::Sparse,
            ),
            false,
        ),
    ]));
    assert_eq!(out.schema(), expected_schema);
    let s = out.column(0).as_struct();
    assert!(s.is_valid(0) && s.is_null(1));
}

#[tokio::test]
async fn resolves_projection_against_sanitized_names() {
    let batch = RecordBatch::try_from_iter([
        ("first name", Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef),
        ("last.name", Arc::new(Int64Array::from(vec![3, 4])) as ArrayRef),
    ])
    .unwrap();
    let layer = ColumnSanitizationLayer::try_new([' ', '.'], '_').unwrap();
    let accessor = MemoryRecordAccessor::new(vec![batch]).layer(layer);

    let mut reader = accessor
        .open(ReadRequest::new("test").with_projection(["last_name", "first_name"]))
        .await
        .unwrap();
    let out = reader.next().await.unwrap().unwrap();
    assert_eq!(field_names(&out.schema()), vec!["last_name", "first_name"]);

    let mut empty = accessor
        .open(ReadRequest::new("test").with_projection(Vec::<String>::new()))
        .await
        .unwrap();
    let empty_out = empty.next().await.unwrap().unwrap();
    assert_eq!((empty_out.num_columns(), empty_out.num_rows()), (0, 2));

    let res = accessor
        .open(ReadRequest::new("test").with_projection(["first name"]))
        .await;
    expect_err_kind(res, ErrorKind::InvalidInput);
}
