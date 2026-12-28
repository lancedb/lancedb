// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! The same reads, against an Embedded table and a mocked remote one.

// A list of one range is a read of one range, not a mistyped range expansion.
#![allow(clippy::single_range_in_vec_init)]

use std::collections::HashMap;
use std::sync::Mutex;

use arrow_array::types::{Int32Type, Int64Type};
use arrow_array::{Int32Array, ListArray, NullArray, StringArray, UInt32Array, UInt64Array};
use arrow_buffer::OffsetBuffer;
use arrow_schema::{ArrowError, DataType, Field, Schema};
use lance_arrow::ARROW_EXT_NAME_KEY;
use lance_arrow::json::ARROW_JSON_EXT_NAME;
use rstest::rstest;

use super::*;
use crate::connect;

#[derive(Clone, Copy, PartialEq)]
pub enum Kind {
    Embedded,
    #[cfg(feature = "remote")]
    Remote,
}

pub fn ids(range: Range<i32>) -> RecordBatch {
    let ids = Arc::new(Int32Array::from_iter_values(range)) as arrow_array::ArrayRef;
    RecordBatch::try_from_iter([("id", ids)]).unwrap()
}

/// Three ten-row fragments with ids 0..30, less the deleted ones.
async fn embedded() -> Table {
    let db = connect("memory://").execute().await.unwrap();
    let table = db
        .create_table("my_table", ids(0..10))
        .execute()
        .await
        .unwrap();
    table.add(ids(10..20)).execute().await.unwrap();
    table.add(ids(20..30)).execute().await.unwrap();
    table.delete("id IN (3, 4, 12, 25)").await.unwrap();
    table
}

pub fn live_ids() -> Vec<i32> {
    (0..30).filter(|id| ![3, 4, 12, 25].contains(id)).collect()
}

/// A server holding one single-column table. Answers in descending row order,
/// as a server that promises no order may.
#[cfg(feature = "remote")]
#[derive(Default)]
pub struct Server {
    versions: Mutex<Vec<RecordBatch>>,
    queries: Mutex<Vec<serde_json::Value>>,
    /// Offsets left out of every answer.
    drops: Vec<u64>,
    /// Publish an empty version once this many queries have been answered.
    truncate_after: Option<usize>,
}

#[cfg(feature = "remote")]
impl Server {
    fn new(versions: Vec<RecordBatch>) -> Self {
        Self {
            versions: Mutex::new(versions),
            ..Default::default()
        }
    }

    fn table(self) -> (Table, Arc<Self>) {
        let server = Arc::new(self);
        let handler = server.clone();
        let table = Table::new_with_handler("my_table", move |request| handler.answer(&request));
        (table, server)
    }

    fn answer(&self, request: &reqwest::Request) -> http::Response<Vec<u8>> {
        let body: serde_json::Value =
            serde_json::from_slice(request.body().unwrap().as_bytes().unwrap()).unwrap();
        let mut versions = self.versions.lock().unwrap();
        let version = body["version"].as_u64().unwrap_or(versions.len() as u64);
        let rows = versions[version as usize - 1].clone();
        if request.url().path().ends_with("/describe/") {
            let schema = lance::arrow::json::JsonSchema::try_from(rows.schema().as_ref()).unwrap();
            let body = serde_json::json!({"version": version, "schema": schema});
            return http::Response::builder()
                .status(200)
                .body(body.to_string().into_bytes())
                .unwrap();
        }

        assert_eq!(request.url().path(), "/v1/table/my_table/query/");
        let mut offsets = body["filter"].as_str().map_or(vec![], |filter| {
            let (_, list) = filter.to_lowercase().split_once(" in ").map_or_else(
                || panic!("not an offset take: {filter}"),
                |(a, b)| (a.to_string(), b.to_string()),
            );
            list.split(|c: char| !c.is_ascii_digit())
                .filter(|n| !n.is_empty())
                .map(|n| n.parse::<u64>().unwrap())
                .filter(|n| *n < rows.num_rows() as u64 && !self.drops.contains(n))
                .collect()
        });
        offsets.sort_unstable_by(|a, b| b.cmp(a));
        let positions = UInt32Array::from_iter_values(offsets.iter().map(|o| *o as u32));
        let taken = arrow_select::take::take(&rows["id"], &positions, None).unwrap();
        let offsets = Arc::new(UInt64Array::from(offsets)) as arrow_array::ArrayRef;
        let schema = rows.schema();
        let (fields, columns): (Vec<_>, Vec<_>) = body["columns"]
            .as_array()
            .unwrap()
            .iter()
            .map(|name| match name.as_str().unwrap() {
                "id" => (schema.field(0).clone(), taken.clone()),
                name => (Field::new(name, DataType::UInt64, false), offsets.clone()),
            })
            .unzip();
        let answer = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();

        let mut queries = self.queries.lock().unwrap();
        queries.push(body);
        if self.truncate_after == Some(queries.len()) {
            versions.push(ids(0..0));
        }
        let mut file = Vec::new();
        let mut writer =
            arrow_ipc::writer::FileWriter::try_new(&mut file, &answer.schema()).unwrap();
        writer.write(&answer).unwrap();
        writer.finish().unwrap();
        drop(writer);
        http::Response::builder()
            .status(200)
            .header("content-type", "application/vnd.apache.arrow.file")
            .body(file)
            .unwrap()
    }
}

async fn open(kind: Kind) -> Table {
    match kind {
        Kind::Embedded => embedded().await,
        #[cfg(feature = "remote")]
        Kind::Remote => {
            let live = Arc::new(Int32Array::from(live_ids())) as arrow_array::ArrayRef;
            let live = RecordBatch::try_from_iter([("id", live)]).unwrap();
            Server::new(vec![ids(0..5), live]).table().0
        }
    }
}

pub fn request(ranges: &[Range<u64>]) -> TakeRangesRequest {
    TakeRangesRequest {
        ranges: ranges.to_vec(),
        select: Select::columns(&["id"]),
        use_rte: None,
    }
}

async fn collect(stream: Result<SendableRecordBatchStream>) -> Result<Vec<i32>> {
    let batches = stream?.try_collect::<Vec<_>>().await?;
    Ok(batches
        .iter()
        .flat_map(|batch| batch["id"].as_primitive::<Int32Type>().values().to_vec())
        .collect())
}

async fn read(table: &Table, ranges: &[Range<u64>]) -> Result<Vec<i32>> {
    collect(table.base_table().take_ranges(request(ranges)).await).await
}

pub fn expected(ranges: &[Range<u64>]) -> Vec<i32> {
    let live = live_ids();
    ranges
        .iter()
        .filter(|range| !range.is_empty())
        .flat_map(|range| live[range.start as usize..range.end as usize].to_vec())
        .collect()
}

#[rstest]
#[case::embedded(Kind::Embedded)]
#[cfg_attr(feature = "remote", case::remote(Kind::Remote))]
#[tokio::test]
async fn reads_ranges_in_request_order(#[case] kind: Kind) {
    let table = open(kind).await;
    for ranges in [
        vec![0..26],
        // across deleted rows and fragment boundaries
        vec![2..5, 6..14],
        // out of order, overlapping, repeated
        vec![20..26, 0..3, 1..4, 20..26],
        // empty ranges are skipped wherever they point
        vec![4..4, 5..7, 900..900],
    ] {
        assert_eq!(
            read(&table, &ranges).await.unwrap(),
            expected(&ranges),
            "{ranges:?}"
        );
    }
    let nothing = table.base_table().take_ranges(request(&[])).await;
    let nothing = nothing.unwrap();
    assert_eq!(nothing.schema().field(0).name(), "id");
    assert!(collect(Ok(nothing)).await.unwrap().is_empty());
}

#[rstest]
#[case::embedded(Kind::Embedded)]
#[cfg_attr(feature = "remote", case::remote(Kind::Remote))]
#[tokio::test]
async fn missing_rows_are_an_error_naming_the_range(#[case] kind: Kind) {
    let table = open(kind).await;
    let ranges = [0..2, 24..28];
    let error = read(&table, &ranges).await.unwrap_err();
    assert!(matches!(error, Error::InvalidInput { .. }), "{error:?}");
    assert!(
        error.to_string().contains("range 1 (offsets 24..28)"),
        "{error}"
    );
    let error = read(&table, &[40..42]).await.unwrap_err();
    assert!(
        error.to_string().contains("range 0 (offsets 40..42)"),
        "{error}"
    );
}

#[rstest]
#[case::embedded(Kind::Embedded)]
#[cfg_attr(feature = "remote", case::remote(Kind::Remote))]
#[tokio::test]
async fn reads_the_checked_out_version(#[case] kind: Kind) {
    let table = open(kind).await;
    table.checkout(1).await.unwrap();
    assert_eq!(
        read(&table, &[3..5]).await.unwrap(),
        [3, 4],
        "version 1 has rows that were deleted later"
    );
}

/// Offsets move when rows are deleted, so takes must not see different versions.
#[tokio::test]
async fn a_write_between_takes_is_not_seen() {
    let table = embedded().await;
    let stream = take_ranges_in_takes_of(table.base_table().as_ref(), request(&[0..26]), 4).await;
    table.delete("true").await.unwrap();
    assert_eq!(collect(stream).await.unwrap(), live_ids());
}

#[cfg(feature = "remote")]
#[tokio::test]
async fn remote_takes_carry_one_version() {
    let mut server = Server::new(vec![ids(0..5), ids(0..26)]);
    server.truncate_after = Some(1);
    let (table, server) = server.table();
    let stream = take_ranges_in_takes_of(table.base_table().as_ref(), request(&[0..26]), 4).await;
    assert_eq!(
        collect(stream).await.unwrap(),
        (0..26).collect::<Vec<i32>>()
    );
    let queries = server.queries.lock().unwrap();
    assert_eq!(queries.len(), 7);
    assert!(queries.iter().all(|query| query["version"] == 2));
}

/// A small read is one request: one query sees one version without pinning.
#[cfg(feature = "remote")]
#[tokio::test]
async fn remote_ranges_share_a_request() {
    let (table, server) = Server::new(vec![ids(0..100)]).table();
    let ranges = [50..60, 0..10, 55..65];
    let rows = read(&table, &ranges).await.unwrap();
    assert_eq!(
        rows,
        (50..60).chain(0..10).chain(55..65).collect::<Vec<_>>()
    );
    assert_eq!(server.queries.lock().unwrap().len(), 1);
}

#[cfg(feature = "remote")]
#[tokio::test]
async fn a_row_the_server_leaves_out_is_an_error() {
    let mut server = Server::new(vec![ids(0..20)]);
    server.drops = vec![12];
    let (table, _) = server.table();
    let error = read(&table, &[0..5, 10..15]).await.unwrap_err();
    let error = error.to_string();
    assert!(
        error.contains("range 1 (offsets 10..15)") && error.contains("offset 12"),
        "{error}"
    );
}

#[tokio::test]
async fn embedded_projections_match_offset_takes() {
    let table = embedded().await;
    // Offsets 8..12 are ids 10, 11, 13 and 14, in the second fragment.
    let ids = [10, 11, 13, 14, 0, 1];
    let row_ids = [1 << 32, (1 << 32) + 1, (1 << 32) + 3, (1 << 32) + 4, 0, 1];
    for (select, expected) in [
        (Select::All, vec![("id", ids)]),
        (
            Select::columns(&["id", "_rowid"]),
            vec![("id", ids), ("_rowid", row_ids)],
        ),
        (
            Select::columns(&["_rowoffset", "id"]),
            vec![("_rowoffset", [8, 9, 10, 11, 0, 1]), ("id", ids)],
        ),
        (
            Select::dynamic(&[("twice", "id * 2")]),
            vec![("twice", [20, 22, 26, 28, 0, 2])],
        ),
    ] {
        let mut request = request(&[8..12, 0..2]);
        request.select = select;
        let native = table.base_table().take_ranges(request.clone()).await;
        let by_offset = take_ranges_by_offset(table.base_table().as_ref(), request).await;
        let [native, by_offset] = [native.unwrap(), by_offset.unwrap()];
        assert_eq!(native.schema(), by_offset.schema());
        for stream in [native, by_offset] {
            let schema = stream.schema();
            let batches = stream.try_collect::<Vec<_>>().await.unwrap();
            let rows = concat_batches(&schema, &batches).unwrap();
            let columns = schema
                .fields()
                .iter()
                .zip(rows.columns())
                .map(|(field, column)| {
                    let column = arrow_cast::cast(column, &DataType::Int64).unwrap();
                    let values = column.as_primitive::<Int64Type>().values().to_vec();
                    (field.name().as_str(), values.try_into().unwrap())
                })
                .collect::<Vec<(&str, [i64; 6])>>();
            assert_eq!(columns, expected);
        }
    }
}

/// Four JSON documents in a column called `name`, as text.
pub fn documents(name: &str) -> RecordBatch {
    let field = Field::new(name, DataType::Utf8, true).with_metadata(HashMap::from([(
        ARROW_EXT_NAME_KEY.to_string(),
        ARROW_JSON_EXT_NAME.to_string(),
    )]));
    let documents = StringArray::from_iter_values((0..4).map(|n| format!(r#"{{"n":{n}}}"#)));
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![field])),
        vec![Arc::new(documents)],
    )
    .unwrap()
}

async fn read_documents(table: &Table, select: Select, name: &str) {
    let request = |ranges: &[Range<u64>]| TakeRangesRequest {
        select: select.clone(),
        ..request(ranges)
    };
    let read = async |ranges: &[Range<u64>]| {
        let stream = table.base_table().take_ranges(request(ranges)).await;
        let stream = stream.unwrap();
        let schema = stream.schema();
        let batches = stream.try_collect::<Vec<_>>().await.unwrap();
        concat_batches(&schema, &batches).unwrap()
    };
    let take = table.take_offsets(vec![2, 3, 0]).preserve_order();
    let take = take.select(select.clone()).execute().await.unwrap();
    let schema = take.schema();
    let batches = take.try_collect::<Vec<_>>().await.unwrap();
    let take = concat_batches(&schema, &batches).unwrap();

    let rows = read(&[2..4, 0..1]).await;
    assert_eq!(rows, take);
    assert_eq!(
        rows[name].as_string::<i32>().iter().collect::<Vec<_>>(),
        [r#"{"n":2}"#, r#"{"n":3}"#, r#"{"n":0}"#].map(Some)
    );
    assert_eq!(read(&[]).await.schema(), schema);
}

/// JSON is stored in a binary form, which readers must not see.
#[tokio::test]
async fn embedded_json_columns_are_text() {
    let db = connect("memory://").execute().await.unwrap();
    let table = db.create_table("my_table", documents("doc"));
    let table = table.execute().await.unwrap();
    for select in [
        Select::columns(&["doc"]),
        Select::dynamic(&[("doc", "doc"), ("twice", "_rowoffset * 2")]),
    ] {
        read_documents(&table, select, "doc").await;
    }
}

#[cfg(feature = "remote")]
#[tokio::test]
async fn remote_json_columns_are_text() {
    let stored = lance_arrow::json::convert_json_columns(&documents("id")).unwrap();
    assert_eq!(stored["id"].data_type(), &DataType::LargeBinary);
    let (table, _) = Server::new(vec![stored]).table();
    read_documents(&table, Select::columns(&["id"]), "id").await;
}

#[tokio::test]
async fn embedded_reads_mix_short_long_and_overlapping_ranges() {
    let db = connect("memory://").execute().await.unwrap();
    let table = db
        .create_table("my_table", ids(0..5000))
        .execute()
        .await
        .unwrap();
    let ranges = [4990..5000, 10..26, 18..34, 100..2100, 18..34, 7..7, 0..1024];
    let expected = ranges
        .iter()
        .cloned()
        .flatten()
        .map(|id| id as i32)
        .collect::<Vec<_>>();
    assert_eq!(read(&table, &ranges).await.unwrap(), expected);
}

#[test]
pub fn short_ranges_share_a_take_and_long_ones_do_not() {
    let short = |start| start..start + 1000;
    let ranges_of = |takes: Vec<Vec<Piece>>| {
        let ranges = |take: Vec<Piece>| take.into_iter().map(|p| p.offsets).collect();
        takes.into_iter().map(ranges).collect::<Vec<Vec<_>>>()
    };
    let mut ranges = vec![short(0), 5..5, short(9000), 0..1024, short(500)];
    assert_eq!(
        ranges_of(group_ranges(&ranges, None)),
        [vec![short(0), short(9000)], vec![0..1024], vec![short(500)]]
    );
    // A shared take stops at 16K rows.
    ranges = (0..40).map(|i| short(i * 1000)).collect();
    let takes = ranges_of(group_ranges(&ranges, None));
    assert_eq!(takes.iter().map(Vec::len).collect::<Vec<_>>(), [16, 16, 8]);
    assert_eq!(takes.concat(), ranges);
}

/// 64 windows of 256 images of 200 KB are 3.3 GB. One batch can address 2 GiB.
#[test]
pub fn takes_of_variable_width_columns_stay_below_the_offset_limit() {
    let windows = (0..64).map(|i| i * 256..(i + 1) * 256).collect::<Vec<_>>();
    assert_eq!(group_ranges(&windows, None).len(), 1);

    let takes = group_ranges(&windows, Some(MAX_ROWS_PER_TAKE));
    assert_eq!(takes.iter().map(Vec::len).collect::<Vec<_>>(), [16; 4]);
    let bytes = takes.iter().map(|take| count_rows(take) * 200_000);
    assert!(bytes.max().unwrap() < i32::MAX as u64);
    // One long window is cut too.
    let takes = group_ranges(&[0..10_000], Some(MAX_ROWS_PER_TAKE));
    assert_eq!(
        takes.iter().map(|t| count_rows(t)).collect::<Vec<_>>(),
        [4096, 4096, 1808]
    );
}

#[test]
pub fn only_types_with_32_bit_offsets_limit_a_take() {
    let list = |item| DataType::new_list(item, true);
    let vector = |item| DataType::new_fixed_size_list(item, 2, true);
    let image = Field::new("bytes", DataType::Binary, true);
    for limited in [
        DataType::Utf8,
        DataType::Binary,
        list(DataType::Int32),
        vector(DataType::Utf8),
        DataType::Struct(vec![image].into()),
    ] {
        assert!(has_offsets(&limited), "{limited}");
    }
    for unlimited in [
        DataType::Int32,
        DataType::LargeBinary,
        vector(DataType::Float32),
    ] {
        assert!(!has_offsets(&unlimited), "{unlimited}");
    }
}

/// A take that arrives in several batches overflows with an error that splits it.
#[test]
pub fn batches_that_overflow_together_are_split() {
    let list = |items: usize| {
        let item = Arc::new(Field::new("item", DataType::Null, true));
        let offsets = OffsetBuffer::from_lengths([items]);
        ListArray::new(item, offsets, Arc::new(NullArray::new(items)), None)
    };
    let (half, rest, over) = (list(1 << 30), list((1 << 30) - 1), list(1 << 30));
    check_offsets(&[&half, &rest]).unwrap();
    let error = Error::from(check_offsets(&[&half, &over]).unwrap_err());
    assert!(may_be_too_large(&error), "{error}");
    // Only the values a slice covers count.
    check_offsets(&[&half, &over.slice(0, 0)]).unwrap();
}

pub fn ids_at(offsets: impl Iterator<Item = u64>) -> RecordBatch {
    let ids = Arc::new(UInt64Array::from_iter_values(offsets)) as arrow_array::ArrayRef;
    RecordBatch::try_from_iter([("id", ids)]).unwrap()
}

/// Values too large for the row limit are read in smaller parts, in order.
#[tokio::test]
async fn an_overflowing_take_is_read_in_parts() {
    // Stands in for a take whose values overflow above `max_rows` rows.
    let read = |max_rows: u64| {
        move |take: Vec<Piece>| async move {
            if count_rows(&take) > max_rows {
                return Err(Error::from(ArrowError::OffsetOverflowError(1 << 31)));
            }
            let offsets = take.into_iter().flat_map(|piece| piece.offsets);
            Ok(ids_at(offsets))
        }
    };
    let take = whole_pieces(&[20..25, 0..6, 3..5]);
    let batches = read_in_parts(take.clone(), read(3)).await.unwrap();
    assert!(batches.iter().all(|batch| batch.num_rows() <= 3));
    let ids = batches
        .iter()
        .flat_map(|batch| batch["id"].as_primitive::<UInt64Type>().values().to_vec())
        .collect::<Vec<_>>();
    assert_eq!(ids, (20..25).chain(0..6).chain(3..5).collect::<Vec<_>>());

    // One row that is too large is an error, as is any other failure.
    let error = read_in_parts(take.clone(), read(0)).await.unwrap_err();
    assert!(may_be_too_large(&error), "{error}");
    let calls = Mutex::new(0);
    let fail = |_| {
        *calls.lock().unwrap() += 1;
        async {
            Err(Error::Runtime {
                message: "no".into(),
            })
        }
    };
    assert!(read_in_parts(take, fail).await.is_err());
    assert_eq!(*calls.lock().unwrap(), 1);
}

/// Arrow panics on some overflows, so a take that panics is read in parts too.
#[tokio::test]
async fn a_panicking_take_is_read_in_parts() {
    let read = |max_rows: u64| {
        move |take: Vec<Piece>| async move {
            assert!(count_rows(&take) <= max_rows, "byte array offset overflow");
            let offsets = take.into_iter().flat_map(|piece| piece.offsets);
            Ok(ids_at(offsets))
        }
    };
    let take = whole_pieces(&[20..25, 0..6, 3..5]);
    let batches = read_in_parts(take.clone(), read(3)).await.unwrap();
    let rows = batches
        .iter()
        .flat_map(|batch| batch["id"].as_primitive::<UInt64Type>().values().to_vec())
        .collect::<Vec<_>>();
    assert_eq!(rows, (20..25).chain(0..6).chain(3..5).collect::<Vec<_>>());

    let error = read_in_parts(take, read(0)).await.unwrap_err().to_string();
    assert!(error.contains("byte array offset overflow"), "{error}");
}

/// The messages are the ones Lance 17 returns for lists that are too long, and
/// for a panic in one of its decode tasks.
#[rstest]
#[case::list(
    "A single batch had more than i32::MAX values and so a large container type is required"
)]
#[case::old_list("Could not create a list array with more than i32::MAX items in a single batch")]
#[case::old_bytes(
    "Could not create array with more than 2GiB of string/binary data in a single batch"
)]
#[case::task("task 7 panicked with message \"byte array offset overflow\"")]
#[tokio::test]
async fn overflows_lance_reports_are_read_in_parts(#[case] message: &str) {
    let read = |take: Vec<Piece>| async move {
        if count_rows(&take) > 3 {
            return Err(lance::Error::invalid_input(message).into());
        }
        Ok(ids_at(take.into_iter().flat_map(|piece| piece.offsets)))
    };
    let batches = read_in_parts(whole_pieces(&[0..10]), read).await.unwrap();
    let rows = batches.iter().map(RecordBatch::num_rows).sum::<usize>();
    assert_eq!(rows, 10);
}

/// A read small enough for one take starts without pinning a version.
#[cfg(feature = "remote")]
#[tokio::test]
async fn a_single_take_that_panics_is_read_in_parts() {
    let server = Arc::new(Server::new(vec![ids(0..20)]));
    let open = |max_rows: usize| {
        let server = server.clone();
        Table::new_with_handler("my_table", move |request: reqwest::Request| {
            let body = request.body().unwrap().as_bytes().unwrap();
            let body: serde_json::Value = serde_json::from_slice(body).unwrap();
            let commas = body["filter"].as_str().map(|f| f.matches(',').count());
            assert!(commas.is_none_or(|n| n < max_rows), "too many rows");
            server.answer(&request)
        })
    };
    let rows = read(&open(8), &[5..20, 0..3]).await.unwrap();
    assert_eq!(rows, (5..20).chain(0..3).collect::<Vec<_>>());

    let error = read(&open(0), &[5..20]).await.unwrap_err().to_string();
    assert!(error.contains("too many rows"), "{error}");
}

/// The real thing: the errors Lance returns are the ones that get split.
#[rstest]
#[case::utf8(DataType::Utf8)]
#[case::binary(DataType::Binary)]
#[tokio::test]
#[ignore = "needs about 4 GB of memory"]
async fn large_values_do_not_overflow(#[case] data_type: DataType) {
    let text = StringArray::from_iter_values((0..256).map(|i| "x".repeat(200_000 + i)));
    let values = arrow_cast::cast(&text, &data_type).unwrap();
    let db = connect("memory://").execute().await.unwrap();
    let rows = RecordBatch::try_from_iter([("value", values)]).unwrap();
    let table = db.create_table("t", rows).execute().await.unwrap();
    let read = |ranges: Vec<Range<u64>>| {
        let request = TakeRangesRequest {
            ranges,
            select: Select::All,
            use_rte: None,
        };
        table.base_table().take_ranges(request)
    };
    let mut rows = 0;
    let mut stream = read(vec![0..256; 64]).await.unwrap();
    while let Some(batch) = stream.try_next().await.unwrap() {
        rows += batch.num_rows();
    }
    assert_eq!(rows, 64 * 256);

    // One take that is over the row limit fails first, then is read in parts.
    let dataset = table.as_native().unwrap().dataset.get().await.unwrap();
    let projection = ProjectionRequest::Schema(Arc::new(dataset.schema().clone()));
    let read = |take: Vec<Piece>| {
        let (dataset, projection) = (dataset.clone(), projection.clone());
        async move {
            let offsets = take.into_iter().flat_map(|piece| piece.offsets);
            Ok(dataset
                .take(&offsets.collect::<Vec<_>>(), projection)
                .await?)
        }
    };
    let take = whole_pieces(&vec![0..256; 47]);
    let batches = read_in_parts(take, read).await.unwrap();
    assert!(batches.len() > 1);
    let rows = batches.iter().map(RecordBatch::num_rows).sum::<usize>();
    assert_eq!(rows, 47 * 256);
}

#[test]
pub fn takes_pack_small_ranges_and_split_large_ones() {
    let takes = split_into_takes(&whole_pieces(&[0..3, 5..5, 10..20, 7..8]), 4);
    let rows = takes
        .iter()
        .map(|take| {
            take.iter()
                .map(|piece| (piece.range, piece.offsets.clone()))
                .collect::<HashMap<_, _>>()
        })
        .collect::<Vec<_>>();
    assert_eq!(
        rows,
        [
            HashMap::from([(0, 0..3), (2, 10..11)]),
            HashMap::from([(2, 11..15)]),
            HashMap::from([(2, 15..19)]),
            HashMap::from([(2, 19..20), (3, 7..8)]),
        ]
    );
}
