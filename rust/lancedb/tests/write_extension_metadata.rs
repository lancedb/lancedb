// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::types::Int32Type;
use arrow_array::{
    Array, ArrayRef, DictionaryArray, FixedSizeListArray, Int32Array, ListArray, MapArray,
    NullArray, RecordBatch, RunArray, StringArray, StructArray, UnionArray, make_array,
};
use arrow_buffer::OffsetBuffer;
use arrow_schema::extension::{EXTENSION_TYPE_METADATA_KEY, EXTENSION_TYPE_NAME_KEY};
use arrow_schema::{DataType, Field, Schema, UnionFields};
use lancedb::{Error, connect};

fn extension(field: Field, name: &str) -> Field {
    field.with_metadata(HashMap::from([(
        EXTENSION_TYPE_NAME_KEY.into(),
        name.into(),
    )]))
}

async fn append(
    input_field: Field,
    values: ArrayRef,
    destination: Field,
    conflict_path: Option<&str>,
) {
    let dir = tempfile::tempdir().unwrap();
    let db = connect(dir.path().to_str().unwrap())
        .execute()
        .await
        .unwrap();
    let table = db
        .create_empty_table("extensions", Arc::new(Schema::new(vec![destination])))
        .execute()
        .await
        .unwrap();
    let batch =
        RecordBatch::try_new(Arc::new(Schema::new(vec![input_field])), vec![values]).unwrap();
    let result = table.add(batch).execute().await;
    if let Some(path) = conflict_path {
        let error = result.unwrap_err();
        assert!(
            matches!(&error, Error::InvalidInput { message } if
                message.contains(&format!("conflicting Arrow extension for field '{path}'"))),
            "{error}"
        );
        assert_eq!(table.count_rows(None).await.unwrap(), 0);
    } else {
        result.unwrap();
        assert_eq!(table.count_rows(None).await.unwrap(), 1);
    }
}

#[rstest::rstest]
#[case::list_view("view", false)]
#[case::large_list_view("large_view", false)]
#[case::dictionary("dictionary", false)]
#[case::map_value("map", false)]
#[case::map_value_matching_extension("map", true)]
#[tokio::test]
async fn checks_positional_struct_extension(
    #[case] wrapper: &str,
    #[case] matching_extension: bool,
) {
    let source = StructArray::from(vec![(
        Arc::new(extension(
            Field::new("incoming", DataType::Int32, true),
            "example.source",
        )),
        Arc::new(Int32Array::from(vec![1])) as ArrayRef,
    )]);
    let target = DataType::Struct(
        vec![extension(
            Field::new("stored", DataType::Int64, true),
            if matching_extension {
                "example.source"
            } else {
                "example.destination"
            },
        )]
        .into(),
    );

    let (values, destination, path): (ArrayRef, _, _) = match wrapper {
        "view" | "large_view" => {
            let source_item = Arc::new(Field::new_list_field(source.data_type().clone(), true));
            let list = ListArray::new(
                source_item.clone(),
                OffsetBuffer::new(vec![0, 1].into()),
                Arc::new(source),
                None,
            );
            let view_type = if wrapper == "view" {
                DataType::ListView(source_item)
            } else {
                DataType::LargeListView(source_item)
            };
            (
                arrow_cast::cast(&list, &view_type).unwrap(),
                DataType::List(Arc::new(Field::new_list_field(target, true))),
                "col.item.stored",
            )
        }
        "dictionary" => (
            Arc::new(DictionaryArray::<Int32Type>::new(
                Int32Array::from(vec![0]),
                Arc::new(source),
            )),
            target,
            "col.stored",
        ),
        "map" => {
            let key = Arc::new(Field::new("key", DataType::Utf8, false));
            let entries = StructArray::from(vec![
                (
                    key.clone(),
                    Arc::new(StringArray::from(vec!["key"])) as ArrayRef,
                ),
                (
                    Arc::new(Field::new("value", source.data_type().clone(), true)),
                    Arc::new(source) as ArrayRef,
                ),
            ]);
            let map = MapArray::new(
                Arc::new(Field::new("entries", entries.data_type().clone(), false)),
                OffsetBuffer::new(vec![0, 1].into()),
                entries,
                None,
                false,
            );
            let target_entries = Field::new(
                "entries",
                DataType::Struct(vec![key, Arc::new(Field::new("value", target, true))].into()),
                false,
            );
            (
                Arc::new(map),
                DataType::Map(Arc::new(target_entries), false),
                "col.entries.value.stored",
            )
        }
        _ => unreachable!(),
    };
    append(
        Field::new("col", values.data_type().clone(), true),
        values,
        Field::new("col", destination, true),
        (!matching_extension).then_some(path),
    )
    .await;
}

#[rstest::rstest]
#[case::run_ends(true, "col.run_ends")]
#[case::run_values(false, "col.values")]
#[tokio::test]
async fn rejects_decoded_run_end_extension_conflicts(#[case] mark_ends: bool, #[case] path: &str) {
    let runs =
        RunArray::<Int32Type>::try_new(&Int32Array::from(vec![1]), &Int32Array::from(vec![1]))
            .unwrap();
    let DataType::RunEndEncoded(ends, values) = runs.data_type() else {
        unreachable!();
    };
    let (ends, values) = if mark_ends {
        (
            Arc::new(extension(ends.as_ref().clone(), "example.source")),
            values.clone(),
        )
    } else {
        (
            ends.clone(),
            Arc::new(extension(values.as_ref().clone(), "example.source")),
        )
    };
    let data_type = DataType::RunEndEncoded(ends, values);
    let array = make_array(
        runs.to_data()
            .into_builder()
            .data_type(data_type.clone())
            .build()
            .unwrap(),
    );
    append(
        Field::new("col", data_type, true),
        array,
        extension(
            Field::new("col", DataType::Int64, true),
            "example.destination",
        ),
        Some(path),
    )
    .await;
}

#[rstest::rstest]
#[case::dictionary(false, "col.item")]
#[case::union_dictionary_arm(true, "col.arm.item")]
#[tokio::test]
async fn rejects_unwrapped_dictionary_item_conflicts(#[case] union: bool, #[case] path: &str) {
    let item = extension(
        Field::new_list_field(DataType::Int32, true),
        "example.source",
    );
    let list =
        FixedSizeListArray::new(Arc::new(item), 1, Arc::new(Int32Array::from(vec![1])), None);
    let values: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::new(
        Int32Array::from(vec![0]),
        Arc::new(list),
    ));
    let values = if union {
        let arm = Field::new("arm", values.data_type().clone(), true);
        Arc::new(
            UnionArray::try_new(
                UnionFields::try_new([0], [arm]).unwrap(),
                vec![0].into(),
                None,
                vec![values],
            )
            .unwrap(),
        )
    } else {
        values
    };
    append(
        Field::new("col", values.data_type().clone(), true),
        values,
        extension(
            Field::new("col", DataType::Int64, true),
            "example.destination",
        ),
        Some(path),
    )
    .await;
}

#[tokio::test]
async fn validates_json_extensions_before_relabelling() {
    let destination = lance_arrow::json::json_field("col", true);
    let text = Field::new("col", DataType::Utf8, true);
    for input in [
        extension(text.clone(), "example.source"),
        text.clone().with_metadata(HashMap::from([(
            EXTENSION_TYPE_METADATA_KEY.into(),
            "example.source".into(),
        )])),
    ] {
        append(
            input,
            Arc::new(StringArray::from(vec!["{}"])),
            destination.clone(),
            Some("col"),
        )
        .await;
    }

    let metadata = HashMap::from([
        (EXTENSION_TYPE_NAME_KEY.into(), "arrow.json".into()),
        (EXTENSION_TYPE_METADATA_KEY.into(), String::new()),
    ]);
    append(
        text.with_metadata(metadata),
        Arc::new(StringArray::from(vec!["{}"])),
        destination,
        None,
    )
    .await;
}

#[tokio::test]
async fn validates_blob_extensions_before_coercion() {
    use arrow_array::BinaryArray;
    let destination = lancedb::blob("col", true);
    let bytes = Field::new("col", DataType::Binary, true);
    let make_bytes = || Arc::new(BinaryArray::from_vec(vec![b"blob"]));
    append(
        extension(bytes.clone(), "example.source"),
        make_bytes(),
        destination.clone(),
        Some("col"),
    )
    .await;

    let payload = StructArray::from(vec![(
        Arc::new(extension(bytes.clone().with_name("data"), "example.source")),
        make_bytes() as ArrayRef,
    )]);
    append(
        Field::new("col", payload.data_type().clone(), true),
        Arc::new(payload),
        destination.clone(),
        Some("col.data"),
    )
    .await;
    append(bytes, make_bytes(), destination.clone(), None).await;
    let payload = StructArray::from(vec![(
        Arc::new(Field::new("data", DataType::Binary, true)),
        make_bytes() as ArrayRef,
    )]);
    for (parameters, conflict_path) in [("", None), ("unexpected", Some("col"))] {
        let mut metadata = destination.metadata().clone();
        metadata.insert(EXTENSION_TYPE_METADATA_KEY.into(), parameters.into());
        append(
            Field::new("col", payload.data_type().clone(), true).with_metadata(metadata),
            Arc::new(payload.clone()),
            destination.clone(),
            conflict_path,
        )
        .await;
    }
    append(
        Field::new("col", DataType::Null, true),
        Arc::new(NullArray::new(1)),
        destination,
        None,
    )
    .await;
}

#[tokio::test]
async fn nullable_input_can_append_to_a_non_nullable_primary_key() {
    use lance_core::datatypes::LANCE_UNENFORCED_PRIMARY_KEY_POSITION;

    let dir = tempfile::tempdir().unwrap();
    let db = connect(dir.path().to_str().unwrap())
        .execute()
        .await
        .unwrap();
    let key = Field::new("id", DataType::Utf8, false).with_metadata(HashMap::from([(
        LANCE_UNENFORCED_PRIMARY_KEY_POSITION.into(),
        "1".into(),
    )]));
    let table = db
        .create_empty_table("keys", Arc::new(Schema::new(vec![key.clone()])))
        .execute()
        .await
        .unwrap();
    let source = Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, true)]));
    let batch = |value| {
        RecordBatch::try_new(
            source.clone(),
            vec![Arc::new(StringArray::from(vec![value]))],
        )
        .unwrap()
    };
    table.add(batch(Some("a"))).execute().await.unwrap();
    assert_eq!(table.schema().await.unwrap().field(0), &key);
    assert!(table.add(batch(None)).execute().await.is_err());
    assert_eq!(table.count_rows(None).await.unwrap(), 1);
}

#[tokio::test]
async fn same_type_and_typed_null_writes_use_destination_metadata() {
    let primitive = Field::new("col", DataType::Int32, true);
    append(
        primitive.clone(),
        Arc::new(Int32Array::from(vec![1])),
        extension(primitive, "example.destination"),
        None,
    )
    .await;

    let destination = extension(
        Field::new(
            "col",
            DataType::List(Arc::new(Field::new_list_field(DataType::Int64, true))),
            true,
        ),
        "example.destination",
    );
    append(
        destination.clone().with_data_type(DataType::Null),
        Arc::new(NullArray::new(1)),
        destination.clone(),
        None,
    )
    .await;
    append(
        destination.clone().with_data_type(DataType::Int32),
        Arc::new(Int32Array::from(vec![1])),
        destination,
        None,
    )
    .await;
}

#[tokio::test]
async fn matching_extension_on_selected_union_arm_is_accepted() {
    let destination = extension(
        Field::new("col", DataType::Int32, true),
        "example.destination",
    );
    let union = UnionArray::try_new(
        UnionFields::try_new([0], [destination.clone().with_name("arm")]).unwrap(),
        vec![0].into(),
        None,
        vec![Arc::new(Int32Array::from(vec![1]))],
    )
    .unwrap();
    append(
        Field::new("col", union.data_type().clone(), true),
        Arc::new(union),
        destination,
        None,
    )
    .await;
}
