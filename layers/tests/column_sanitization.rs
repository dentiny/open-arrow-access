use std::{
    collections::HashMap,
    num::NonZeroUsize,
    sync::{Arc, Mutex},
};

use arrow_array::{
    Array, ArrayRef, FixedSizeListArray, Int32Array, Int64Array, ListArray, MapArray, RecordBatch,
    StringArray, StructArray, UnionArray, cast::AsArray,
};
use arrow_buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field, Fields, Schema, SchemaRef, UnionFields, UnionMode};
use open_arrow_access_core::{
    Accessor, AccessorExt, BytePosition, ErrorKind, OrderRequirement, PositionedBatch,
    PositionedRecordReader, ReadRequest, RecordCapability, RecordMetadata, RecordReader, Result,
    ScanPartition, ScanPlan, ScanPlanner, StreamReader, async_trait,
};
use open_arrow_access_layers::{ColumnSanitizationLayer, ParallelReadLayer};
use open_arrow_access_test_support::MemoryRecordAccessor as MemoryAccessor;

fn column_names(schema: &Schema) -> Vec<&str> {
    schema
        .fields()
        .iter()
        .map(|field| field.name().as_str())
        .collect()
}

#[test]
fn rejects_replacement_in_unacceptable_set() {
    let error = ColumnSanitizationLayer::try_new([' ', '.', '_'], '_').unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidInput);
}

#[tokio::test]
async fn sanitizes_top_level_columns_and_preserves_metadata_and_values() {
    let schema = Arc::new(
        Schema::new(vec![
            Field::new("first name", DataType::Utf8, false)
                .with_metadata(HashMap::from([("k".into(), "v1".into())])),
            Field::new("a.b-c/d", DataType::Int64, true)
                .with_metadata(HashMap::from([("unit".into(), "ms".into())])),
            Field::new("clean", DataType::Int32, false),
        ])
        .with_metadata(HashMap::from([("table".into(), "metrics".into())])),
    );
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec!["alice", "bob"])),
            Arc::new(Int64Array::from(vec![Some(10), None])),
            Arc::new(Int32Array::from(vec![1, 2])),
        ],
    )
    .unwrap();

    let layer = ColumnSanitizationLayer::try_new([' ', '.', '-', '/'], '_').unwrap();
    assert_eq!(layer.sanitize_name("a.b-c/d"), "a_b_c_d");
    assert_eq!(layer.replacement(), '_');
    assert_eq!(layer.unacceptable().len(), 4);

    let accessor = MemoryAccessor::new(vec![batch]).layer(layer);

    let meta = accessor.metadata(ReadRequest::new("test")).await.unwrap();
    assert_eq!(
        column_names(&meta.schema),
        vec!["first_name", "a_b_c_d", "clean"]
    );
    assert_eq!(meta.schema.metadata().get("table"), Some(&"metrics".into()));
    assert_eq!(meta.schema.field(0).metadata().get("k"), Some(&"v1".into()));
    assert!(!meta.schema.field(0).is_nullable());
    assert!(meta.schema.field(1).is_nullable());
    assert_eq!(
        meta.schema.field(1).metadata().get("unit"),
        Some(&"ms".into())
    );

    let inspected = accessor
        .inspect_metadata(ReadRequest::new("test"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(inspected.schema, meta.schema);

    let mut reader = accessor.open(ReadRequest::new("test")).await.unwrap();
    assert_eq!(reader.metadata().schema, meta.schema);
    let out = reader.next().await.unwrap().unwrap();
    assert_eq!(out.schema(), meta.schema);
    assert_eq!(
        out.column(0).as_string::<i32>().iter().collect::<Vec<_>>(),
        vec![Some("alice"), Some("bob")]
    );
    assert_eq!(
        out.column(1)
            .as_primitive::<arrow_array::types::Int64Type>()
            .iter()
            .collect::<Vec<_>>(),
        vec![Some(10), None]
    );
    assert!(reader.next().await.unwrap().is_none());

    // open_sequential should behave identically.
    let mut seq = accessor
        .open_sequential(ReadRequest::new("test"))
        .await
        .unwrap();
    assert_eq!(seq.metadata().schema, meta.schema);
    assert_eq!(seq.next().await.unwrap().unwrap().num_rows(), 2);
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
async fn supports_unicode_characters() {
    let batch = RecordBatch::try_from_iter([(
        "价格（元）",
        Arc::new(Int64Array::from(vec![42])) as ArrayRef,
    )])
    .unwrap();
    let layer = ColumnSanitizationLayer::try_new(['（', '）'], '_').unwrap();
    let mut reader = MemoryAccessor::new(vec![batch])
        .layer(layer)
        .open(ReadRequest::new("test"))
        .await
        .unwrap();
    let out = reader.next().await.unwrap().unwrap();
    assert_eq!(column_names(&out.schema()), vec!["价格_元_"]);
}

#[tokio::test]
async fn detects_top_level_and_nested_name_collisions() {
    let batch = RecordBatch::try_from_iter([
        ("a.b", Arc::new(Int64Array::from(vec![1])) as ArrayRef),
        ("a-b", Arc::new(Int64Array::from(vec![2])) as ArrayRef),
    ])
    .unwrap();
    let layer = ColumnSanitizationLayer::try_new(['.', '-'], '_').unwrap();
    let err = match MemoryAccessor::new(vec![batch])
        .layer(layer.clone())
        .open(ReadRequest::new("test"))
        .await
    {
        Ok(_) => panic!("expected collision error"),
        Err(err) => err,
    };
    assert_eq!(err.kind(), ErrorKind::InvalidInput);

    // Nested struct collision.
    let nested_fields = Fields::from(vec![
        Field::new("x.y", DataType::Int64, false),
        Field::new("x-y", DataType::Int64, false),
    ]);
    let nested_schema = Arc::new(Schema::new(vec![Field::new(
        "s",
        DataType::Struct(nested_fields),
        false,
    )]));
    let err = layer.transform_schema(&nested_schema).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidInput);
}

#[tokio::test]
async fn sanitizes_nested_struct_list_fixed_list_map_and_union_fields() {
    // Inner struct: { "sub.a": Int64, "sub-b": Utf8 }
    let inner_fields = Fields::from(vec![
        Field::new("sub.a", DataType::Int64, false),
        Field::new("sub-b", DataType::Utf8, true),
    ]);
    let struct_arr = Arc::new(
        StructArray::try_new(
            inner_fields.clone(),
            vec![
                Arc::new(Int64Array::from(vec![10, 20])) as ArrayRef,
                Arc::new(StringArray::from(vec![Some("x"), None])) as ArrayRef,
            ],
            Some(NullBuffer::from(vec![true, false])),
        )
        .unwrap(),
    );

    // List<Struct>
    let list_values = Arc::new(
        StructArray::try_new(
            inner_fields.clone(),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef,
                Arc::new(StringArray::from(vec![Some("a"), Some("b"), None])) as ArrayRef,
            ],
            None,
        )
        .unwrap(),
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
            list_values.clone(),
            None,
        )
        .unwrap(),
    );

    // FixedSizeList<Struct, 1>
    let fixed_values = Arc::new(
        StructArray::try_new(
            inner_fields.clone(),
            vec![
                Arc::new(Int64Array::from(vec![7, 8])) as ArrayRef,
                Arc::new(StringArray::from(vec![Some("p"), Some("q")])) as ArrayRef,
            ],
            None,
        )
        .unwrap(),
    );
    let fixed_list_arr =
        Arc::new(FixedSizeListArray::try_new(list_field, 1, fixed_values, None).unwrap());

    // Map<Utf8, Struct>
    let map_entries_fields = Fields::from(vec![
        Field::new("key", DataType::Utf8, false),
        Field::new("value", DataType::Struct(inner_fields.clone()), true),
    ]);
    let map_entries = StructArray::try_new(
        map_entries_fields.clone(),
        vec![
            Arc::new(StringArray::from(vec!["k1", "k2"])) as ArrayRef,
            Arc::new(
                StructArray::try_new(
                    inner_fields,
                    vec![
                        Arc::new(Int64Array::from(vec![100, 200])) as ArrayRef,
                        Arc::new(StringArray::from(vec![Some("m1"), Some("m2")])) as ArrayRef,
                    ],
                    None,
                )
                .unwrap(),
            ) as ArrayRef,
        ],
        None,
    )
    .unwrap();
    let map_field = Arc::new(Field::new(
        "entries",
        DataType::Struct(map_entries_fields),
        false,
    ));
    let map_arr = Arc::new(
        MapArray::try_new(
            map_field,
            OffsetBuffer::new(ScalarBuffer::from(vec![0i32, 1, 2])),
            map_entries,
            None,
            false,
        )
        .unwrap(),
    );

    // Union<a.1: Int64, b-2: Utf8>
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
    assert_eq!(
        column_names(&out.schema()),
        vec![
            "top_struct",
            "top_list",
            "top_fixed",
            "top_map",
            "top_union"
        ]
    );

    // Check Struct child names & validity preserved.
    let s = out.column(0).as_struct();
    assert_eq!(s.column_names(), vec!["sub_a", "sub_b"]);
    assert!(s.is_valid(0));
    assert!(s.is_null(1));

    // Check List<Struct> child names.
    let out_schema = out.schema();
    let DataType::List(item_field) = out_schema.field(1).data_type() else {
        panic!("expected list");
    };
    let DataType::Struct(list_struct_fields) = item_field.data_type() else {
        panic!("expected struct inside list");
    };
    assert_eq!(
        list_struct_fields
            .iter()
            .map(|f| f.name().as_str())
            .collect::<Vec<_>>(),
        vec!["sub_a", "sub_b"]
    );

    // Check FixedSizeList<Struct> child names.
    let DataType::FixedSizeList(fixed_item, 1) = out_schema.field(2).data_type() else {
        panic!("expected fixed size list");
    };
    let DataType::Struct(fixed_struct_fields) = fixed_item.data_type() else {
        panic!("expected struct inside fixed size list");
    };
    assert_eq!(
        fixed_struct_fields
            .iter()
            .map(|f| f.name().as_str())
            .collect::<Vec<_>>(),
        vec!["sub_a", "sub_b"]
    );

    // Check Map<Utf8, Struct> keeps entries/key/value and sanitizes value struct.
    let DataType::Map(entries_field, _) = out_schema.field(3).data_type() else {
        panic!("expected map");
    };
    assert_eq!(entries_field.name(), "entries");
    let DataType::Struct(kv) = entries_field.data_type() else {
        panic!("expected map struct");
    };
    assert_eq!(kv[0].name(), "key");
    assert_eq!(kv[1].name(), "value");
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

    // Check Union field names.
    let DataType::Union(union_fields, UnionMode::Sparse) = out_schema.field(4).data_type() else {
        panic!("expected union");
    };
    let union_names: Vec<&str> = union_fields
        .iter()
        .map(|(_, f)| f.name().as_str())
        .collect();
    assert_eq!(union_names, vec!["a_1", "b_2"]);
}

#[derive(Clone)]
struct ProjectionSpyAccessor {
    inner: MemoryAccessor,
    seen_projections: Arc<Mutex<Vec<Option<Vec<String>>>>>,
}

#[async_trait]
impl Accessor for ProjectionSpyAccessor {
    type Request = ReadRequest;
    type Reader = dyn RecordReader;

    fn capability(&self) -> RecordCapability {
        self.inner.capability()
    }

    async fn metadata(&self, request: ReadRequest) -> Result<RecordMetadata> {
        self.seen_projections
            .lock()
            .unwrap()
            .push(request.options.projection.clone());
        self.inner.metadata(request).await
    }

    async fn open(&self, request: ReadRequest) -> Result<Box<dyn RecordReader>> {
        self.seen_projections
            .lock()
            .unwrap()
            .push(request.options.projection.clone());
        self.inner.open(request).await
    }
}

#[tokio::test]
async fn projection_with_sanitized_names_and_pushdown() {
    let batch = RecordBatch::try_from_iter([
        (
            "first name",
            Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef,
        ),
        (
            "last.name",
            Arc::new(Int64Array::from(vec![3, 4])) as ArrayRef,
        ),
        ("age", Arc::new(Int64Array::from(vec![5, 6])) as ArrayRef),
    ])
    .unwrap();
    let schema = batch.schema();

    // Without source_schema: opens unprojected and projects to sanitized names in caller order.
    let seen = Arc::new(Mutex::new(Vec::new()));
    let spy = ProjectionSpyAccessor {
        inner: MemoryAccessor::new(vec![batch.clone()]),
        seen_projections: seen.clone(),
    };
    let layer = ColumnSanitizationLayer::try_new([' ', '.'], '_').unwrap();
    let accessor = spy.layer(layer.clone());

    let mut reader = accessor
        .open(ReadRequest::new("test").with_projection(["age", "first_name"]))
        .await
        .unwrap();
    let out = reader.next().await.unwrap().unwrap();
    assert_eq!(column_names(&out.schema()), vec!["age", "first_name"]);
    assert_eq!(seen.lock().unwrap().as_slice(), &[None]);

    // Empty projection preserves row counts with zero columns.
    let mut empty_reader = accessor
        .open(ReadRequest::new("test").with_projection(Vec::<String>::new()))
        .await
        .unwrap();
    let empty_out = empty_reader.next().await.unwrap().unwrap();
    assert_eq!(empty_out.num_columns(), 0);
    assert_eq!(empty_out.num_rows(), 2);

    // Unknown sanitized column returns InvalidInput.
    let err = match accessor
        .open(ReadRequest::new("test").with_projection(["first name"]))
        .await
    {
        Ok(_) => panic!("expected unknown projection field"),
        Err(err) => err,
    };
    assert_eq!(err.kind(), ErrorKind::InvalidInput);

    // With source_schema: pushes down original source column names.
    let seen_pushdown = Arc::new(Mutex::new(Vec::new()));
    let spy_pushdown = ProjectionSpyAccessor {
        inner: MemoryAccessor::new(vec![batch]),
        seen_projections: seen_pushdown.clone(),
    };
    let pushdown_accessor = spy_pushdown.layer(layer.with_source_schema(schema));
    let mut reader = pushdown_accessor
        .open(ReadRequest::new("test").with_projection(["last_name", "first_name"]))
        .await
        .unwrap();
    let out = reader.next().await.unwrap().unwrap();
    assert_eq!(column_names(&out.schema()), vec!["last_name", "first_name"]);
    assert_eq!(
        seen_pushdown.lock().unwrap().as_slice(),
        &[Some(vec!["last.name".into(), "first name".into()])]
    );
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
        (
            "col 2",
            Arc::new(Int64Array::from(vec![10, 20])) as ArrayRef,
        ),
    ])
    .unwrap();
    let b2 = RecordBatch::try_from_iter([
        ("col.1", Arc::new(Int64Array::from(vec![3, 4])) as ArrayRef),
        (
            "col 2",
            Arc::new(Int64Array::from(vec![30, 40])) as ArrayRef,
        ),
    ])
    .unwrap();
    let source = PartitionedMemoryAccessor {
        schema: b1.schema(),
        partitions: vec![vec![b1], vec![b2]],
    };
    let layer = ColumnSanitizationLayer::try_new(['.', ' '], '_').unwrap();
    let parallel =
        ParallelReadLayer::new(NonZeroUsize::new(2).unwrap(), NonZeroUsize::new(2).unwrap());

    // Sanitization inside ParallelReadLayer (uses ScanPlanner).
    let accessor = source.layer(layer).layer(parallel);
    let mut reader = accessor
        .open(ReadRequest::new("test").with_projection(["col_2", "col_1"]))
        .await
        .unwrap();
    assert_eq!(
        column_names(&reader.metadata().schema),
        vec!["col_2", "col_1"]
    );
    let mut col1: Vec<i64> = Vec::new();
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

#[tokio::test]
async fn wrap_reader_and_wrap_positioned_reader_preserve_positions() {
    let batch = RecordBatch::try_from_iter([(
        "bad.col",
        Arc::new(Int64Array::from(vec![10, 20])) as ArrayRef,
    )])
    .unwrap();
    let layer = ColumnSanitizationLayer::try_new(['.'], '_').unwrap();

    // wrap_reader
    let raw = MemoryAccessor::new(vec![batch.clone()])
        .open(ReadRequest::new("test"))
        .await
        .unwrap();
    let mut wrapped = layer.wrap_reader(raw).unwrap();
    let out = wrapped.next().await.unwrap().unwrap();
    assert_eq!(column_names(&out.schema()), vec!["bad_col"]);

    // wrap_positioned_reader
    let metadata = RecordMetadata {
        schema: batch.schema(),
        source: None,
    };
    let positions = vec![BytePosition::Stored(100), BytePosition::Stored(200)];
    let positioned = PositionedBatch::try_new(batch, positions.clone()).unwrap();
    let stream = futures::stream::iter(vec![Ok(positioned)]);
    let pos_reader: Box<dyn PositionedRecordReader> = Box::new(StreamReader::records(
        stream,
        metadata,
        OrderRequirement::PreserveGlobal,
    ));
    let mut wrapped_pos = layer.wrap_positioned_reader(pos_reader).unwrap();
    let out_pos = wrapped_pos.next().await.unwrap().unwrap();
    assert_eq!(column_names(&out_pos.batch().schema()), vec!["bad_col"]);
    assert_eq!(out_pos.positions(), positions.as_slice());
}
