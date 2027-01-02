# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors


import numpy as np
import pandas as pd
import pytest
from lancedb.context import contextualize
from lancedb.exceptions import MissingColumnError, MissingValueError
from lancedb.index import BTree, FTS


@pytest.fixture
def raw_df() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "token": [
                "The",
                "quick",
                "brown",
                "fox",
                "jumped",
                "over",
                "the",
                "lazy",
                "dog",
                "I",
                "love",
                "sandwiches",
            ],
            "document_id": [1, 1, 1, 1, 1, 1, 1, 1, 1, 2, 2, 2],
        }
    )


def test_contextualizer(raw_df: pd.DataFrame):
    result = (
        contextualize(raw_df)
        .window(6)
        .stride(3)
        .text_col("token")
        .groupby("document_id")
        .to_pandas()["token"]
        .to_list()
    )

    assert result == [
        "The quick brown fox jumped over",
        "fox jumped over the lazy dog",
        "the lazy dog",
        "I love sandwiches",
    ]


def test_contextualizer_with_threshold(raw_df: pd.DataFrame):
    result = (
        contextualize(raw_df)
        .window(np.int64(6))
        .stride(np.uint32(3))
        .text_col("token")
        .groupby("document_id")
        .min_window_size(np.int32(4))
        .to_pandas()["token"]
        .to_list()
    )

    assert result == [
        "The quick brown fox jumped over",
        "fox jumped over the lazy dog",
    ]


@pytest.mark.parametrize("option", ["window", "stride", "min_window_size"])
@pytest.mark.parametrize(
    "value", [None, 0, -1, True, False, 1.5, np.timedelta64(1, "D")]
)
def test_contextualizer_rejects_invalid_window_sizes(
    raw_df: pd.DataFrame, option, value
):
    context = contextualize(raw_df).window(1).stride(1).min_window_size(1)
    context.text_col("token")
    getattr(context, option)(value)

    with pytest.raises(
        MissingValueError, match=rf"^{option} must be a positive integer"
    ):
        context.to_pandas()


@pytest.mark.parametrize("groupby", ["missing", ["document_id", "missing"]])
def test_contextualizer_rejects_missing_groupby_column(raw_df: pd.DataFrame, groupby):
    context = (
        contextualize(raw_df).window(1).stride(1).text_col("token").groupby(groupby)
    )

    with pytest.raises(MissingColumnError) as exc_info:
        context.to_pandas()

    assert isinstance(exc_info.value, KeyError)
    assert exc_info.value.column_name == "missing"


@pytest.mark.parametrize(
    "groupby",
    [
        "document_id",
        ["document_id", "section"],
        ("document", "id"),
        "chapter",
        ["first", "second", "first"],
    ],
)
def test_contextualizer_accepts_unit_window_sizes_and_valid_groupby(groupby):
    raw_df = pd.DataFrame(
        {
            "token": ["alpha", "beta", "gamma"],
            "document_id": [2, 1, 2],
            "section": [1, 1, 1],
            ("document", "id"): [2, 1, 2],
        },
        index=pd.Index([2, 1, 2], name="chapter"),
    )
    result = (
        contextualize(raw_df)
        .window(1)
        .stride(1)
        .min_window_size(1)
        .text_col("token")
        .groupby(groupby)
        .to_pandas()
    )

    pd.testing.assert_frame_equal(result, raw_df.iloc[[0, 2, 1]])


def test_contextualizer_groupby_preserves_input_group_order():
    raw_df = pd.DataFrame(
        {
            "token": ["first", "group", "second", "group"],
            "document_id": [2, 2, 1, 1],
        }
    )

    result = (
        contextualize(raw_df)
        .window(2)
        .stride(2)
        .text_col("token")
        .groupby("document_id")
        .to_pandas()
    )

    assert result.index.to_list() == [0, 2]
    assert result["token"].to_list() == ["first group", "second group"]


def test_contextualizer_empty_dataframe_groupby():
    raw_df = pd.DataFrame(
        {
            "token": pd.Series(dtype="object"),
            "document_id": pd.Series(dtype="int64"),
        }
    )
    ungrouped = contextualize(raw_df).window(6).stride(3).text_col("token").to_pandas()
    grouped = (
        contextualize(raw_df)
        .window(6)
        .stride(3)
        .text_col("token")
        .groupby("document_id")
        .to_pandas()
    )

    pd.testing.assert_frame_equal(grouped, ungrouped)


def test_contextualizer_all_nan_group_keys():
    raw_df = pd.DataFrame(
        {
            "token": ["The", "quick", "brown"],
            "document_id": [None, None, None],
        }
    )
    result = (
        contextualize(raw_df)
        .window(2)
        .stride(1)
        .text_col("token")
        .groupby("document_id")
        .to_pandas()
    )

    # pandas drops null group keys, so no rows are left to window
    empty = (
        contextualize(raw_df.iloc[0:0])
        .window(2)
        .stride(1)
        .text_col("token")
        .to_pandas()
    )
    pd.testing.assert_frame_equal(result, empty)


@pytest.mark.parametrize("error_args", [(), ("inner",)])
def test_contextualizer_callable_groupby_preserves_key_error(
    raw_df: pd.DataFrame, error_args
):
    def bad_key(_idx):
        raise KeyError(*error_args)

    context = (
        contextualize(raw_df).window(1).stride(1).text_col("token").groupby(bad_key)
    )

    with pytest.raises(KeyError) as exc_info:
        context.to_pandas()

    assert not isinstance(exc_info.value, MissingColumnError)
    assert exc_info.value.args == error_args


def test_contextualizer_grouper_validation():
    raw_df = pd.DataFrame(
        {
            "token": ["alpha", "beta", "gamma"],
            "document_id": [2, 1, 2],
        },
        index=pd.Index([2, 1, 2], name="chapter"),
    )

    by_col = (
        contextualize(raw_df)
        .window(1)
        .stride(1)
        .text_col("token")
        .groupby(pd.Grouper(key="document_id"))
        .to_pandas()
    )
    by_level = (
        contextualize(raw_df)
        .window(1)
        .stride(1)
        .text_col("token")
        .groupby(pd.Grouper(level="chapter"))
        .to_pandas()
    )
    pd.testing.assert_frame_equal(by_col, raw_df.iloc[[0, 2, 1]])
    pd.testing.assert_frame_equal(by_level, raw_df.iloc[[0, 2, 1]])

    for bad_grouper, expected_col in [
        (pd.Grouper(key="missing"), "missing"),
        ([pd.Grouper(key="missing")], "missing"),
        (pd.Grouper(key="chapter"), "chapter"),
    ]:
        with pytest.raises(MissingColumnError) as exc_info:
            (
                contextualize(raw_df)
                .window(1)
                .stride(1)
                .text_col("token")
                .groupby(bad_grouper)
                .to_pandas()
            )
        assert exc_info.value.column_name == expected_col


def test_contextualizer_row_aligned_list_preserves_element_key_error():
    class BadHash:
        def __hash__(self):
            raise KeyError("bad_hash")

    raw_df = pd.DataFrame({"token": ["a", "b"], "document_id": [1, 2]})
    context = (
        contextualize(raw_df)
        .window(1)
        .stride(1)
        .text_col("token")
        .groupby([BadHash(), "x"])
    )

    with pytest.raises(KeyError) as exc_info:
        context.to_pandas()

    assert not isinstance(exc_info.value, MissingColumnError)
    assert exc_info.value.args == ("bad_hash",)


@pytest.mark.parametrize("missing_key", [99, ("missing", "col")])
def test_contextualizer_rejects_missing_non_string_groupby_keys(missing_key):
    raw_df = pd.DataFrame({"token": ["a", "b"], "document_id": [1, 2]})
    context = (
        contextualize(raw_df).window(1).stride(1).text_col("token").groupby(missing_key)
    )

    with pytest.raises(MissingColumnError) as exc_info:
        context.to_pandas()

    assert exc_info.value.column_name == missing_key


def test_contextualizer_unhashable_tuple_groupby_raises_type_error(
    raw_df: pd.DataFrame,
):
    context = (
        contextualize(raw_df).window(1).stride(1).text_col("token").groupby(([1],))
    )

    with pytest.raises(TypeError):
        context.to_pandas()


@pytest.mark.parametrize("window,min_window_size", [(3, 5), (1, 2)])
def test_contextualizer_rejects_min_window_size_gt_window(window, min_window_size):
    df = pd.DataFrame({"text": ["a", "b", "c", "d", "e"]})
    context = (
        contextualize(df)
        .window(window)
        .stride(1)
        .min_window_size(min_window_size)
        .text_col("text")
    )

    with pytest.raises(
        ValueError, match=r"^min_window_size must be less than or equal to window$"
    ):
        context.to_pandas()


def test_contextualizer_min_window_size_bounds_and_defaults():
    df = pd.DataFrame({"text": ["a", "b", "c", "d", "e"]})
    assert contextualize(df).window(3).stride(1).text_col("text").to_pandas()[
        "text"
    ].to_list() == ["a b c", "b c d", "c d e", "d e"]
    assert contextualize(df).window(3).stride(1).min_window_size(3).text_col(
        "text"
    ).to_pandas()["text"].to_list() == ["a b c", "b c d", "c d e"]
    assert contextualize(df).window(1).stride(1).text_col("text").to_pandas()[
        "text"
    ].to_list() == ["a", "b", "c", "d", "e"]


@pytest.mark.parametrize(
    "text",
    [
        pd.Series(["a", None, "b", None, None]),
        pd.Series(["a", float("nan"), "b", None, pd.NA], dtype=object),
        pd.Series(["a", None, "b", None, None], dtype="string"),
    ],
)
def test_contextualizer_skips_null_text(text):
    df = pd.DataFrame({"text": text, "row": range(5)})
    result = contextualize(df).window(2).stride(1).text_col("text").to_pandas()
    assert result["text"].to_list() == ["a", "b", "b", ""]
    assert result["row"].to_list() == [0, 1, 2, 3]


@pytest.fixture
def chunk_table(tmp_path):
    import lancedb

    data = [
        {
            "doc_id": "a",
            "position": 0,
            "text": "alpha zero",
            "kind": "keep",
            "vector": [0.1, 0.0],
        },
        {
            "doc_id": "b",
            "position": 0,
            "text": "beta zero",
            "kind": "keep",
            "vector": [5.0, 0.0],
        },
        {
            "doc_id": "a",
            "position": 1,
            "text": "alpha one",
            "kind": "keep",
            "vector": [0.0, 0.0],
        },
        {
            "doc_id": "a",
            "position": 3,
            "text": "alpha three",
            "kind": "other",
            "vector": [4.0, 0.0],
        },
        {
            "doc_id": "b",
            "position": 2,
            "text": "beta two",
            "kind": "keep",
            "vector": [6.0, 0.0],
        },
        {
            "doc_id": "a",
            "position": 4,
            "text": "alpha four",
            "kind": "keep",
            "vector": [7.0, 0.0],
        },
    ]
    table = lancedb.connect(tmp_path).create_table("chunks", data)
    table.create_index("doc_id", config=BTree())
    return table


def _search_context(query, radius=1):
    from lancedb.context import search_with_context

    return search_with_context(
        query,
        document_column="doc_id",
        position_column="position",
        text_column="text",
        radius=radius,
    )


def test_search_context_keeps_rank_filters_and_batches_lookup(chunk_table, monkeypatch):
    from lancedb.query import LanceEmptyQueryBuilder

    query = (
        chunk_table.search([0.0, 0.0])
        .where("kind = 'keep'")
        .select(["doc_id", "position"])
        .limit(3)
    )
    baseline = query.to_arrow()
    plans = []
    execute = LanceEmptyQueryBuilder.to_arrow

    def count_lookup(self, **kwargs):
        plans.append(self.explain_plan())
        return execute(self, **kwargs)

    monkeypatch.setattr(LanceEmptyQueryBuilder, "to_arrow", count_lookup)
    result = _search_context(query, radius=3)
    assert result.drop_columns(["context_chunks"]) == baseline
    assert len(plans) == 1
    assert "ScalarIndexQuery" in plans[0] or "MaterializeIndex" in plans[0]
    assert result["context_chunks"].to_pylist() == [
        [
            {"position": 0, "text": "alpha zero"},
            {"position": 1, "text": "alpha one"},
            {"position": 4, "text": "alpha four"},
        ],
        [{"position": 0, "text": "alpha zero"}, {"position": 1, "text": "alpha one"}],
        [{"position": 0, "text": "beta zero"}, {"position": 2, "text": "beta two"}],
    ]
    assert query.to_arrow() == baseline


def test_search_context_uses_one_snapshot(chunk_table, monkeypatch):
    query = chunk_table.search([0.0, 0.0]).select(["doc_id", "position"]).limit(1)
    pin = chunk_table._pin_current_snapshot

    def pin_before_append():
        pinned = pin()
        chunk_table.add(
            [
                {
                    "doc_id": "a",
                    "position": 2,
                    "text": "later",
                    "kind": "keep",
                    "vector": [9.0, 0.0],
                }
            ]
        )
        return pinned

    monkeypatch.setattr(chunk_table, "_pin_current_snapshot", pin_before_append)
    result = _search_context(query)
    assert result["context_chunks"].to_pylist() == [
        [{"position": 0, "text": "alpha zero"}, {"position": 1, "text": "alpha one"}]
    ]
    assert chunk_table.count_rows() == 7


@pytest.mark.parametrize("kind", ["fts", "hybrid"])
def test_search_context_accepts_other_ranked_queries(chunk_table, kind):
    chunk_table.create_index("text", config=FTS())
    if kind == "fts":
        query = chunk_table.search("alpha", query_type="fts")
    else:
        query = chunk_table.search(query_type="hybrid").vector([0.0, 0.0]).text("alpha")
    query = query.select(["doc_id", "position"]).limit(2)
    baseline = query.to_arrow()
    result = _search_context(query)
    assert result.drop_columns(["context_chunks"]) == baseline
    for doc, pos, context in zip(
        result["doc_id"].to_pylist(),
        result["position"].to_pylist(),
        result["context_chunks"].to_pylist(),
    ):
        assert any(chunk["position"] == pos for chunk in context)
        assert all(
            chunk["text"].startswith("alpha" if doc == "a" else "beta")
            for chunk in context
        )


def test_search_context_empty_and_zero_radius(chunk_table):
    query = chunk_table.search([0.0, 0.0]).select(["doc_id", "position"]).limit(1)
    zero = _search_context(query, radius=0)
    assert zero["context_chunks"].to_pylist() == [
        [{"position": 1, "text": "alpha one"}]
    ]
    empty = _search_context(query.where("kind = 'missing'"))
    assert empty.num_rows == 0
    assert (
        empty.schema.field("context_chunks").type
        == zero.schema.field("context_chunks").type
    )


@pytest.mark.parametrize("radius", [-1, True, 1.5, 4096])
def test_search_context_rejects_unbounded_requests(chunk_table, radius):
    query = chunk_table.search([0.0, 0.0]).select(["doc_id", "position"]).limit(2)
    with pytest.raises(ValueError, match="radius|planned context"):
        _search_context(query, radius=radius)


def test_search_context_rejects_duplicate_keys(chunk_table):
    chunk_table.add(
        [
            {
                "doc_id": "a",
                "position": 0,
                "text": "duplicate zero",
                "kind": "keep",
                "vector": [9.0, 0.0],
            }
        ]
    )
    query = chunk_table.search([0.0, 0.0]).select(["doc_id", "position"]).limit(1)
    with pytest.raises(ValueError, match="duplicate document and position"):
        _search_context(query)


def test_search_context_integer_documents_and_position_bound(tmp_path):
    import lancedb
    import pyarrow as pa

    data = pa.table(
        {
            "doc_id": pa.array([1, 1, 2], type=pa.int16()),
            "position": pa.array([126, 127, 127], type=pa.int8()),
            "text": ["previous", "center", "other document"],
            "vector": pa.array(
                [[1.0, 0.0], [0.0, 0.0], [2.0, 0.0]], type=pa.list_(pa.float32(), 2)
            ),
        }
    )
    table = lancedb.connect(tmp_path).create_table("chunks", data)
    query = table.search([0.0, 0.0]).select(["doc_id", "position"]).limit(1)
    result = _search_context(query, radius=2)
    assert result["context_chunks"].to_pylist() == [
        [{"position": 126, "text": "previous"}, {"position": 127, "text": "center"}]
    ]


def test_search_context_rejects_unsupported_queries(chunk_table):
    with pytest.raises(TypeError, match="ranked search"):
        _search_context(chunk_table.search().limit(1))
    with pytest.raises(ValueError, match="explicit positive query limit"):
        _search_context(chunk_table.search([0.0, 0.0]))
    with pytest.raises(ValueError, match="include document and position"):
        _search_context(chunk_table.search([0.0, 0.0]).select(["position"]).limit(1))
    with pytest.raises(NotImplementedError, match="base table snapshot"):
        _search_context(chunk_table.search([0.0, 0.0]).use_rte(True).limit(1))


def test_search_context_preserves_display_column_names(tmp_path):
    import lancedb
    from lancedb.context import search_with_context

    table = lancedb.connect(tmp_path).create_table(
        "chapters",
        [
            {
                "Chapter ID": "first",
                "Paragraph Number": 0,
                "Body Text": "opening",
                "vector": [0.0, 0.0],
            },
            {
                "Chapter ID": "first",
                "Paragraph Number": 1,
                "Body Text": "continuation",
                "vector": [2.0, 0.0],
            },
        ],
    )
    query = table.search([0.0, 0.0]).limit(1)
    baseline = query.to_arrow()
    result = search_with_context(
        query,
        document_column="Chapter ID",
        position_column="Paragraph Number",
        text_column="Body Text",
    )
    assert result.drop_columns(["context_chunks"]) == baseline
    assert result["context_chunks"].to_pylist() == [
        [
            {"Paragraph Number": 0, "Body Text": "opening"},
            {"Paragraph Number": 1, "Body Text": "continuation"},
        ]
    ]


def test_search_context_reuses_snapshot_embedding_configuration(tmp_path, monkeypatch):
    import lancedb
    import pyarrow as pa
    from lancedb.embeddings import get_registry
    from lancedb.embeddings.base import TextEmbeddingFunction
    from lancedb.embeddings.registry import EmbeddingFunctionConfig

    registry = get_registry()

    @registry.register("test-context-snapshot-embedding")
    class ContextEmbedding(TextEmbeddingFunction):
        coordinate: float

        def ndims(self):
            return 2

        def generate_embeddings(self, texts):
            return [[self.coordinate, 0.0] for _ in texts]

    data = pa.table(
        {
            "doc_id": ["first", "second"],
            "position": [0, 0],
            "text": ["opening", "closing"],
            "vector": pa.array([[0.0, 0.0], [8.0, 0.0]], pa.list_(pa.float32(), 2)),
        }
    )
    db = lancedb.connect(tmp_path)

    def create_table(coordinate, mode="create"):
        metadata = registry.get_table_metadata(
            [
                EmbeddingFunctionConfig(
                    source_column="text",
                    vector_column="vector",
                    function=ContextEmbedding.create(coordinate=coordinate),
                ),
            ]
        )
        table = db.create_table(
            "chapters", data.replace_schema_metadata(metadata), mode=mode
        )
        table.create_index("text", config=FTS())
        return table

    table = create_table(0)
    restore = registry._restore
    restored = []

    def track_restore(name, args):
        if name == "test-context-snapshot-embedding":
            restored.append(args["coordinate"])
        return restore(name, args)

    monkeypatch.setattr(registry, "_restore", track_restore)
    query = table.search("unmatched", query_type="hybrid").limit(1)
    assert _search_context(query)["doc_id"].to_pylist() == ["first"]
    explicit = (
        table.search(query_type="hybrid").vector("unmatched").text("unmatched").limit(1)
    )
    assert _search_context(explicit)["doc_id"].to_pylist() == ["first"]
    assert restored == [0]

    pin = table._pin_current_snapshot

    def pin_then_refresh():
        pinned = pin()
        create_table(8, mode="overwrite")
        table.checkout_latest()
        return pinned

    with monkeypatch.context() as refresh:
        refresh.setattr(table, "_pin_current_snapshot", pin_then_refresh)
        assert _search_context(explicit)["doc_id"].to_pylist() == ["first"]
    assert _search_context(query)["doc_id"].to_pylist() == ["second"]
    assert restored == [0, 8]


@pytest.mark.parametrize("kind", ["vector", "fts", "hybrid"])
@pytest.mark.parametrize("cap", [1, 2])
def test_search_with_document_cap_preserves_ranked_candidates(chunk_table, kind, cap):
    from lancedb.context import search_with_document_cap

    if kind == "vector":
        query = chunk_table.search([0.0, 0.0])
    else:
        chunk_table.create_index("text", config=FTS())
        if kind == "fts":
            query = chunk_table.search("alpha beta", query_type="fts")
        else:
            query = (
                chunk_table.search(query_type="hybrid")
                .vector([0.0, 0.0])
                .text("alpha beta")
            )
    query = query.where("kind = 'keep'").select(["doc_id", "position"])
    candidates = query.limit(6).to_arrow()
    assert candidates.num_rows > 2
    assert set(candidates["doc_id"].to_pylist()) == {"a", "b"}
    baseline = query.limit(4).to_arrow()
    result = search_with_document_cap(
        query, document_column="doc_id", max_per_document=cap, candidate_limit=6
    )
    counts = {}
    accepted = []
    for i, doc in enumerate(candidates["doc_id"].to_pylist()):
        if counts.get(doc, 0) < cap:
            accepted.append(i)
            counts[doc] = counts.get(doc, 0) + 1
    assert result == candidates.take(accepted[:4])
    assert query.to_arrow() == baseline


@pytest.mark.parametrize("kind", ["vector", "fts"])
def test_search_with_document_cap_requires_ordered_candidates(
    chunk_table, monkeypatch, kind
):
    from lancedb.context import search_with_document_cap

    if kind == "vector":
        query = chunk_table.search([0.0, 0.0])
    else:
        chunk_table.create_index("text", config=FTS())
        query = chunk_table.search("alpha beta", query_type="fts")
    expected = query.limit(6).to_arrow()
    query.limit(1).ordered_results(False)
    execute = type(query).to_arrow
    ordering = []

    def capture_order(self, **kwargs):
        ordering.append(self._ordered_results)
        return execute(self, **kwargs)

    monkeypatch.setattr(type(query), "to_arrow", capture_order)
    result = search_with_document_cap(
        query, document_column="doc_id", max_per_document=1, candidate_limit=6
    )
    assert ordering == [True]
    assert result == expected.slice(0, 1)
    assert query._ordered_results is False
    assert query._limit == 1


def test_search_with_document_cap_does_not_expand_candidate_pool(chunk_table):
    from lancedb.context import search_with_document_cap

    query = chunk_table.search([0.0, 0.0]).limit(2)
    limited = search_with_document_cap(
        query, document_column="doc_id", max_per_document=1, candidate_limit=2
    )
    assert limited["doc_id"].to_pylist() == ["a"]
    expanded = search_with_document_cap(
        query, document_column="doc_id", max_per_document=1, candidate_limit=6
    )
    assert expanded["doc_id"].to_pylist() == ["a", "b"]
    assert query.to_arrow()["doc_id"].to_pylist() == ["a", "a"]


def test_search_with_document_cap_empty(chunk_table):
    from lancedb.context import search_with_document_cap

    query = chunk_table.search([0.0, 0.0]).where("kind = 'absent'").limit(2)
    result = search_with_document_cap(
        query, document_column="doc_id", max_per_document=1, candidate_limit=6
    )
    assert result.num_rows == 0
    assert result.schema == query.to_arrow().schema


@pytest.mark.parametrize(
    "cap, candidate_limit", [(0, 5), (False, 5), (1.5, 5), (1, 0), (1, 2), (1, 4097)]
)
def test_search_with_document_cap_rejects_invalid_bounds(
    chunk_table, cap, candidate_limit
):
    from lancedb.context import search_with_document_cap

    with pytest.raises(ValueError, match="max_per_document|candidate_limit"):
        search_with_document_cap(
            chunk_table.search([0.0, 0.0]).limit(3),
            document_column="doc_id",
            max_per_document=cap,
            candidate_limit=candidate_limit,
        )


def test_search_with_document_cap_requires_ranked_explicit_query(chunk_table):
    from lancedb.context import search_with_document_cap

    def diverse(query):
        return search_with_document_cap(
            query, document_column="doc_id", max_per_document=1, candidate_limit=6
        )

    with pytest.raises(TypeError, match="ranked"):
        diverse(chunk_table.search().limit(2))
    with pytest.raises(ValueError, match="explicit positive"):
        diverse(chunk_table.search([0.0, 0.0]))
    with pytest.raises(ValueError, match="projection"):
        diverse(chunk_table.search([0.0, 0.0]).select(["position"]).limit(2))
    with pytest.raises(NotImplementedError, match="offset"):
        diverse(chunk_table.search([0.0, 0.0]).offset(1).limit(2))
    with pytest.raises(NotImplementedError, match="one query vector"):
        diverse(chunk_table.search([[0.0, 0.0], [1.0, 0.0]]).limit(2))


def test_search_with_document_cap_integer_document_ids(tmp_path):
    import lancedb
    from lancedb.context import search_with_document_cap

    table = lancedb.connect(tmp_path).create_table(
        "documents",
        [
            {"document": 7, "vector": [0.0, 0.0]},
            {"document": 7, "vector": [1.0, 0.0]},
            {"document": 8, "vector": [2.0, 0.0]},
        ],
    )
    result = search_with_document_cap(
        table.search([0.0, 0.0]).limit(2),
        document_column="document",
        max_per_document=1,
        candidate_limit=3,
    )
    assert result["document"].to_pylist() == [7, 8]

    table.add([{"document": None, "vector": [3.0, 0.0]}])
    with pytest.raises(ValueError, match="non-null"):
        search_with_document_cap(
            table.search([0.0, 0.0]).limit(2),
            document_column="document",
            max_per_document=1,
            candidate_limit=4,
        )


@pytest.mark.parametrize("kind", ["vector", "hybrid"])
def test_context_and_document_cap_support_multivector_columns(tmp_path, kind):
    import lancedb
    import pyarrow as pa
    from lancedb.context import search_with_document_cap

    vectors = [[[0.0, 0.0], [1.0, 0.0]], [[0.1, 0.0], [1.0, 0.0]], [[5.0, 5.0]]]
    table = lancedb.connect(tmp_path).create_table(
        "chunks",
        pa.table(
            {
                "doc_id": ["a", "a", "b"],
                "position": [0, 1, 0],
                "text": ["alpha zero", "alpha one", "beta zero"],
                "vector": pa.array(vectors, pa.list_(pa.list_(pa.float32(), 2))),
            }
        ),
    )
    table.create_index("text", config=FTS())
    if kind == "vector":
        query = table.search(vectors[0])
    else:
        query = table.search(query_type="hybrid").vector(vectors[0]).text("alpha beta")
    query = query.select(["doc_id", "position"]).limit(2)

    result = _search_context(query)
    assert result.drop_columns(["context_chunks"]) == query.to_arrow()
    assert result["context_chunks"][0].as_py() == [
        {"position": 0, "text": "alpha zero"},
        {"position": 1, "text": "alpha one"},
    ]
    capped = search_with_document_cap(
        query, document_column="doc_id", max_per_document=1, candidate_limit=3
    )
    assert capped["doc_id"].to_pylist() == ["a", "b"]
