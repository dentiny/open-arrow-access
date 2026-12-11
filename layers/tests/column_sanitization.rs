use std::{collections::HashMap, num::NonZeroUsize, sync::Arc};

use arrow_array::{
    Array, ArrayRef, FixedSizeListArray, Int32Array, Int64Array, ListArray, MapArray, RecordBatch,
    StringArray, StructArray, UnionArray, cast::AsArray,
};
use arrow_buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field, Fields, Schema, SchemaRef, UnionFields, UnionMode};
use open_arrow_access_core::{
    Accessor, AccessorExt, ErrorKind, OrderRequirement, ReadRequest, RecordCapability,
    RecordMetadata, RecordReader, Result, ScanPartition, ScanPlan, ScanPlanner, async_trait,
};
use open_arrow_access_layers::{ColumnSanitizationLayer, ParallelReadLayer};
use open_arrow_access_test_support::MemoryRecordAccessor as MemoryAccessor;

fn column_names(schema: &Schema) -> Vec<&str> {
    schema.fields().iter().map(|f| f.name().as_str()).collect()
}

#[test]
fn rejects_replacement_in_unacceptable_set() {
    let err = ColumnSanitizationLayer::try_new([' ', '.', '_'], '_').unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidInput);
}

#[tokio::test]
async fn sanitizes_top_level_columns_preserving_metadata_and_unicode() {
    let schema = Arc::new(
        Schema::new(vec![
            Field::new("first name", DataType::Utf8, false)
                .with_metadata(HashMap::from([("k".into(), "v1".into())])),
            Field::new("a.b-c/d", DataType::Int64, true)
                .with_metadata(HashMap::from([("unit".into(), "ms".into())])),
            Field::new("价格（元）", DataType::Int32, false),
        ])
        .with_metadata(HashMap::from([("table".into(), "metrics".into())])),
    );
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(vec!["alice", "bob"])),
            Arc::new(Int64Array::from(vec![Some(10), None])),
            Arc::new(Int32Array::from(vec![1, 2])),
        ],
    )
    .unwrap();

    let layer = ColumnSanitizationLayer::try_new([' ', '.', '-', '/', '（', '）'], '_').unwrap();
    let accessor = MemoryAccessor::new(vec![batch]).layer(layer);

    let meta = accessor.metadata(ReadRequest::new("test")).await.unwrap();
    assert_eq!(
        column_names(&meta.schema),
        vec!["first_name", "a_b_c_d", "价格_元_"]
    );
    assert_eq!(meta.schema.metadata().get("table"), Some(&"metrics".into()));
    assert_eq!(meta.schema.field(0).metadata().get("k"), Some(&"v1".into()));
    assert!(!meta.schema.field(0).is_nullable());
    assert!(meta.schema.field(1).is_nullable());

    let inspected = accessor
        .inspect_metadata(ReadRequest::new("test"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(inspected.schema, meta.schema);

    let mut reader = accessor.open(ReadRequest::new("test")).await.unwrap();
    let out = reader.next().await.unwrap().unwrap();
    assert_eq!(out.schema(), meta.schema);
    assert_eq!(
        out.column(0).as_string::<i32>().iter().collect::<Vec<_>>(),
        vec![Some("alice"), Some("bob")]
    );
    assert!(reader.next().await.unwrap().is_none());
}

#[tokio::test]
async fn empty_unacceptable_set_is_passthrough() {
    let batch = RecordBatch::try_from_iter([(
        "keep.me",
        Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef,
    )])
    .unwrap();
    let layer = ColumnSanitizationLayer::try_new([], '_').unwrap();
    let mut reader = MemoryAccessor::new(vec![batch.clone()])
        .layer(layer)
        .open(ReadRequest::new("test"))
        .await
        .unwrap();
    assert_eq!(reader.next().await.unwrap().unwrap(), batch);
}

#[tokio::test]
async fn detects_top_level_and_nested_name_collisions() {
    let layer = ColumnSanitizationLayer::try_new(['.', '-'], '_').unwrap();

    let batch = RecordBatch::try_from_iter([
        ("a.b", Arc::new(Int64Array::from(vec![1])) as ArrayRef),
        ("a-b", Arc::new(Int64Array::from(vec![2])) as ArrayRef),
    ])
    .unwrap();
    let err = match MemoryAccessor::new(vec![batch])
        .layer(layer.clone())
        .open(ReadRequest::new("test"))
        .await
    {
        Ok(_) => panic!("expected collision error"),
        Err(err) => err,
    };
    assert_eq!(err.kind(), ErrorKind::InvalidInput);

    let nested_schema = Arc::new(Schema::new(vec![Field::new(
        "s",
        DataType::Struct(Fields::from(vec![
            Field::new("x.y", DataType::Int64, false),
            Field::new("x-y", DataType::Int64, false),
        ])),
        false,
    )]));
    assert_eq!(
        layer.transform_schema(&nested_schema).unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
}

#[tokio::test]
async fn sanitizes_nested_struct_list_fixed_list_map_and_union_fields() {
    let inner_fields = Fields::from(vec![
        Field::new("sub.a", DataType::Int64, false),
        Field::new("sub-b", DataType::Utf8, true),
    ]);
    let make_struct = |nums: Vec<i64>, strs: Vec<Option<&str>>, nulls: Option<NullBuffer>| {
        Arc::new(
            StructArray::try_new(
                inner_fields.clone(),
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
    let list_field = Arc::new(Field::new(
        "item",
        DataType::Struct(inner_fields.clone()),
        true,
    ));
    let list_arr = Arc::new(
        ListArray::try_new(
            list_field.clone(),
            OffsetBuffer::new(ScalarBuffer::from(vec![0i32, 2, 3])),
            make_struct(vec![1, 2, 3], vec![Some("a"), Some("b"), None], None),
            None,
        )
        .unwrap(),
    );
    let fixed_list_arr = Arc::new(
        FixedSizeListArray::try_new(
            list_field,
            1,
            make_struct(vec![7, 8], vec![Some("p"), Some("q")], None),
            None,
        )
        .unwrap(),
    );

    let map_entries_fields = Fields::from(vec![
        Field::new("key", DataType::Utf8, false),
        Field::new("value", DataType::Struct(inner_fields.clone()), true),
    ]);
    let map_entries = StructArray::try_new(
        map_entries_fields.clone(),
        vec![
            Arc::new(StringArray::from(vec!["k1", "k2"])) as ArrayRef,
            make_struct(vec![100, 200], vec![Some("m1"), Some("m2")], None) as ArrayRef,
        ],
        None,
    )
    .unwrap();
    let map_arr = Arc::new(
        MapArray::try_new(
            Arc::new(Field::new(
                "entries",
                DataType::Struct(map_entries_fields),
                false,
            )),
            OffsetBuffer::new(ScalarBuffer::from(vec![0i32, 1, 2])),
            map_entries,
            None,
            false,
        )
        .unwrap(),
    );

    let union_fields = UnionFields::try_new(
        vec![0, 1],
        vec![
            Field::new("a.1", DataType::Int64, false),
            Field::new("b-2", DataType::Utf8, false),
        ],
    )
    .unwrap();
    let union_arr = Arc::new(
        UnionArray::try_new(
            union_fields,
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
        ("top fixed", fixed_list_arr as ArrayRef),
        ("top/map", map_arr as ArrayRef),
        ("top:union", union_arr as ArrayRef),
    ])
    .unwrap();

    let layer = ColumnSanitizationLayer::try_new(['.', '-', ' ', '/', ':'], '_').unwrap();
    let mut reader = MemoryAccessor::new(vec![batch])
        .layer(layer)
        .open(ReadRequest::new("test"))
        .await
        .unwrap();
    let out = reader.next().await.unwrap().unwrap();
    let out_schema = out.schema();

    assert_eq!(
        column_names(&out_schema),
        vec![
            "top_struct",
            "top_list",
            "top_fixed",
            "top_map",
            "top_union"
        ]
    );
    let s = out.column(0).as_struct();
    assert_eq!(s.column_names(), vec!["sub_a", "sub_b"]);
    assert!(s.is_valid(0) && s.is_null(1));

    let DataType::List(item) = out_schema.field(1).data_type() else {
        panic!("expected list");
    };
    let DataType::Struct(fields) = item.data_type() else {
        panic!("expected struct");
    };
    assert_eq!(
        fields.iter().map(|f| f.name().as_str()).collect::<Vec<_>>(),
        vec!["sub_a", "sub_b"]
    );

    let DataType::FixedSizeList(item, 1) = out_schema.field(2).data_type() else {
        panic!("expected fixed size list");
    };
    let DataType::Struct(fields) = item.data_type() else {
        panic!("expected struct");
    };
    assert_eq!(
        fields.iter().map(|f| f.name().as_str()).collect::<Vec<_>>(),
        vec!["sub_a", "sub_b"]
    );

    let DataType::Map(entries, _) = out_schema.field(3).data_type() else {
        panic!("expected map");
    };
    let DataType::Struct(kv) = entries.data_type() else {
        panic!("expected map struct");
    };
    assert_eq!(
        (
            entries.name().as_str(),
            kv[0].name().as_str(),
            kv[1].name().as_str()
        ),
        ("entries", "key", "value")
    );
    let DataType::Struct(val_fields) = kv[1].data_type() else {
        panic!("expected struct in map value");
    };
    assert_eq!(
        val_fields
            .iter()
            .map(|f| f.name().as_str())
            .collect::<Vec<_>>(),
        vec!["sub_a", "sub_b"]
    );

    let DataType::Union(u_fields, UnionMode::Sparse) = out_schema.field(4).data_type() else {
        panic!("expected union");
    };
    assert_eq!(
        u_fields
            .iter()
            .map(|(_, f)| f.name().as_str())
            .collect::<Vec<_>>(),
        vec!["a_1", "b_2"]
    );
}

#[tokio::test]
async fn projection_resolves_sanitized_names_and_empty_projection() {
    let batch = RecordBatch::try_from_iter([
        ("first name", Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef),
        ("last.name", Arc::new(Int64Array::from(vec![3, 4])) as ArrayRef),
        ("age", Arc::new(Int64Array::from(vec![5, 6])) as ArrayRef),
    ])
    .unwrap();
    let layer = ColumnSanitizationLayer::try_new([' ', '.'], '_').unwrap();
    let accessor = MemoryAccessor::new(vec![batch]).layer(layer);

    let mut reader = accessor
        .open(ReadRequest::new("test").with_projection(["age", "first_name"]))
        .await
        .unwrap();
    let out = reader.next().await.unwrap().unwrap();
    assert_eq!(column_names(&out.schema()), vec!["age", "first_name"]);

    let mut empty = accessor
        .open(ReadRequest::new("test").with_projection(Vec::<String>::new()))
        .await
        .unwrap();
    let empty_out = empty.next().await.unwrap().unwrap();
    assert_eq!((empty_out.num_columns(), empty_out.num_rows()), (0, 2));

    let err = match accessor
        .open(ReadRequest::new("test").with_projection(["first name"]))
        .await
    {
        Ok(_) => panic!("expected unknown projection field"),
        Err(err) => err,
    };
    assert_eq!(err.kind(), ErrorKind::InvalidInput);
}

#[derive(Clone)]
struct PartitionedMemoryAccessor {
    partitions: Vec<Vec<RecordBatch>>,
    schema: SchemaRef,
}

#[async_trait]
impl Accessor for PartitionedMemoryAccessor {
    type Request = ReadRequest;
    type Reader = dyn RecordReader;

    fn capability(&self) -> RecordCapability {
        RecordCapability::sequential(OrderRequirement::Reorderable)
    }

    async fn open(&self, request: ReadRequest) -> Result<Box<dyn RecordReader>> {
        Ok(Box::new(self.plan_scan(request).await?.into_reader()))
    }
}

#[async_trait]
impl ScanPlanner for PartitionedMemoryAccessor {
    async fn plan_scan(&self, request: ReadRequest) -> Result<ScanPlan> {
        let resolved = request.options.resolve_projection(&self.schema)?;
        let metadata = RecordMetadata {
            schema: resolved.schema.clone(),
            source: None,
        };
        let partitions = self
            .partitions
            .iter()
            .cloned()
            .map(|batches| {
                let req = request.clone();
                Box::pin(async move { MemoryAccessor::new(batches).open(req).await })
                    as ScanPartition
            })
            .collect();
        Ok(ScanPlan::new(metadata, partitions).with_ordering(OrderRequirement::Reorderable))
    }
}

#[tokio::test]
async fn scan_planner_composes_with_parallel_read_layer() {
    let b1 = RecordBatch::try_from_iter([
        ("col.1", Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef),
        ("col 2", Arc::new(Int64Array::from(vec![10, 20])) as ArrayRef),
    ])
    .unwrap();
    let b2 = RecordBatch::try_from_iter([
        ("col.1", Arc::new(Int64Array::from(vec![3, 4])) as ArrayRef),
        ("col 2", Arc::new(Int64Array::from(vec![30, 40])) as ArrayRef),
    ])
    .unwrap();
    let source = PartitionedMemoryAccessor {
        schema: b1.schema(),
        partitions: vec![vec![b1], vec![b2]],
    };
    let layer = ColumnSanitizationLayer::try_new(['.', ' '], '_').unwrap();
    let parallel =
        ParallelReadLayer::new(NonZeroUsize::new(2).unwrap(), NonZeroUsize::new(2).unwrap());

    let accessor = source.layer(layer).layer(parallel);
    let mut reader = accessor
        .open(ReadRequest::new("test").with_projection(["col_2", "col_1"]))
        .await
        .unwrap();
    assert_eq!(column_names(&reader.metadata().schema), vec!["col_2", "col_1"]);

    let mut col1 = Vec::new();
    while let Some(batch) = reader.next().await.unwrap() {
        assert_eq!(column_names(&batch.schema()), vec!["col_2", "col_1"]);
        col1.extend(
            batch
                .column(1)
                .as_primitive::<arrow_array::types::Int64Type>()
                .values(),
        );
    }
    assert_eq!(col1, vec![1, 2, 3, 4]);
}
