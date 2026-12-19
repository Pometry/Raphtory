use arrow::datatypes::{DataType, Field, FieldRef, Fields, UnionFields, UnionMode};
use raphtory::export::datatype_without_string_views;
use std::sync::Arc;

fn field(name: &str, data_type: DataType) -> FieldRef {
    Arc::new(Field::new(name, data_type, true))
}

/// A type that nests `leaf` in every nested type.
fn nested(leaf: DataType) -> DataType {
    let map_entries = DataType::Struct(Fields::from(vec![
        Field::new("key", leaf.clone(), false),
        Field::new("value", leaf.clone(), true),
    ]));
    let union_fields: UnionFields = [(0, field("u", leaf.clone()))].into_iter().collect();
    DataType::Struct(Fields::from(vec![
        field("list", DataType::List(field("item", leaf.clone()))),
        field("list_view", DataType::ListView(field("item", leaf.clone()))),
        field(
            "fixed_size_list",
            DataType::FixedSizeList(field("item", leaf.clone()), 2),
        ),
        field(
            "large_list",
            DataType::LargeList(field("item", leaf.clone())),
        ),
        field(
            "large_list_view",
            DataType::LargeListView(field("item", leaf.clone())),
        ),
        field("union", DataType::Union(union_fields, UnionMode::Sparse)),
        field(
            "dictionary",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(leaf.clone())),
        ),
        field(
            "map",
            DataType::Map(Arc::new(Field::new("entries", map_entries, false)), false),
        ),
        field(
            "run_end_encoded",
            DataType::RunEndEncoded(
                Arc::new(Field::new("run_ends", DataType::Int32, false)),
                field("values", leaf),
            ),
        ),
    ]))
}

#[test]
fn string_views_are_replaced_in_every_nested_type() {
    assert_eq!(
        datatype_without_string_views(&nested(DataType::Utf8View)),
        nested(DataType::Utf8)
    );
}
