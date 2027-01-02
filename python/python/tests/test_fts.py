# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

# Copyright 2023 LanceDB Developers
#
#  Licensed under the Apache License, Version 2.0 (the "License");
#  you may not use this file except in compliance with the License.
#  You may obtain a copy of the License at
#      http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.
import json
import os
import random
import shutil
import sys
from unittest import mock
from pathlib import Path
import zipfile

import lancedb as ldb
from lancedb._lancedb import RecordBatchStream
from lancedb.arrow import AsyncRecordBatchReader
from lancedb.db import DBConnection
from lancedb.index import FTS
from lancedb.query import (
    BoostQuery,
    CombinedFieldsQuery,
    DocumentGranularity,
    FullTextOperator,
    FullTextSearchQuery,
    MatchQuery,
    MultiMatchQuery,
    PhraseQuery,
    BooleanQuery,
    ColumnOrdering,
    Occur,
    LanceFtsQueryBuilder,
)
from lancedb.rerankers import LinearCombinationReranker, MRRReranker, RRFReranker
import numpy as np
import pyarrow as pa
import pytest
import pytest_asyncio
from utils import exception_output

TEST_LANGUAGE_MODEL_HOME = Path(__file__).parent / "models"


@pytest.mark.skipif(not hasattr(pa, "json_"), reason="requires PyArrow JSON type")
@pytest.mark.parametrize("block_size", [128, 256])
def test_json_fts(tmp_path, block_size):
    db = ldb.connect(tmp_path)
    data = pa.table(
        {
            "id": [0, 1, 2, 3],
            "doc": pa.array(
                [
                    '{"title":"brown fox","meta":{"tag":"nature"},"author":"alice"}',
                    '{"title":"blue car","meta":{"tag":"city"}}',
                    '{"title":"brown bear","meta":{"tag":"nature"}}',
                    '{"title":"red fox","author":"alice"}',
                ],
                type=pa.json_(),
            ),
        }
    )
    table = db.create_table("json_fts", data)
    table.create_index("doc", config=FTS(block_size=block_size), name="doc_fts")
    table = db.open_table("json_fts")
    index = table.list_indices()[0]
    with pytest.raises(ValueError, match="Snippets require a text index"):
        table.snippet_generator("doc_fts", "brown")
    assert index.name == "doc_fts"
    assert index.index_type == "FTS"
    assert index.columns == ["doc"]
    stats = table.index_stats("doc_fts")
    assert stats.num_indexed_rows == 4
    assert stats.num_unindexed_rows == 0

    for query, expected in [
        ("title,str,brown", [0, 2]),
        ("meta.tag,str,nature", [0, 2]),
        ("author,str,alice", [0, 3]),
        ("title,str,alice", []),
        ("title,str,title", []),
    ]:
        search = table.search(query, query_type="fts", fts_columns="doc")
        assert sorted(row["id"] for row in search.to_list()) == expected
        plan = search.explain_plan(True)
        assert "MatchQuery" in plan, plan
        assert "FlatMatchQuery" not in plan, plan


@pytest.mark.skipif(not hasattr(pa, "json_"), reason="requires PyArrow JSON type")
@pytest.mark.asyncio
async def test_json_fts_async(tmp_path):
    db = await ldb.connect_async(tmp_path)
    table = await db.create_table(
        "json_fts",
        pa.table({"doc": pa.array(['{"meta":{"tag":"nature"}}'], type=pa.json_())}),
    )
    await table.create_index("doc", config=FTS())
    search = table.query().nearest_to_text(MatchQuery("meta.tag,str,nature", "doc"))
    assert len(await search.to_list()) == 1
    plan = await search.explain_plan(True)
    assert "MatchQuery" in plan, plan
    assert "FlatMatchQuery" not in plan, plan


@pytest.mark.parametrize("dtype", [pa.binary(), pa.large_binary()])
def test_fts_rejects_raw_binary(tmp_path, dtype):
    table = ldb.connect(tmp_path).create_table(
        "binary_fts", pa.table({"doc": pa.array([b'{"title":"brown"}'], type=dtype)})
    )
    with pytest.raises(ValueError, match="FTS.*lance.json.*raw binary"):
        table.create_index("doc", config=FTS())
    assert table.list_indices() == []


@pytest.fixture
def table(tmp_path) -> ldb.table.LanceTable:
    # Use local random state to avoid affecting other tests
    rng = np.random.RandomState(42)
    local_random = random.Random(42)
    db = ldb.connect(tmp_path)
    vectors = [rng.randn(128) for _ in range(100)]

    text_nouns = ("puppy", "car")
    text2_nouns = ("rabbit", "girl", "monkey")
    verbs = ("runs", "hits", "jumps", "drives", "barfs")
    adv = ("crazily.", "dutifully.", "foolishly.", "merrily.", "occasionally.")
    adj = ("adorable", "clueless", "dirty", "odd", "stupid")
    text = [
        " ".join(
            [
                text_nouns[local_random.randrange(0, len(text_nouns))],
                verbs[local_random.randrange(0, 5)],
                adv[local_random.randrange(0, 5)],
                adj[local_random.randrange(0, 5)],
            ]
        )
        for _ in range(100)
    ]
    text2 = [
        " ".join(
            [
                text2_nouns[local_random.randrange(0, len(text2_nouns))],
                verbs[local_random.randrange(0, 5)],
                adv[local_random.randrange(0, 5)],
                adj[local_random.randrange(0, 5)],
            ]
        )
        for _ in range(100)
    ]
    count = [local_random.randint(1, 10000) for _ in range(100)]
    table = db.create_table(
        "test",
        data=pa.table(
            {
                "vector": vectors,
                "id": [i % 2 for i in range(100)],
                "text": text,
                "text2": text2,
                "nested": [{"text": t} for t in text],
                "count": count,
            }
        ),
    )
    return table


@pytest.fixture
def language_model_home(monkeypatch, tmp_path):
    model_home = tmp_path / "language-models"
    shutil.copytree(TEST_LANGUAGE_MODEL_HOME, model_home)
    monkeypatch.setenv("LANCE_LANGUAGE_MODEL_HOME", str(model_home))
    return model_home


@pytest.fixture
def lindera_ipadic(language_model_home):
    model_path = language_model_home / "lindera" / "ipadic"
    extracted_model = model_path / "main"
    config_path = model_path / "config.yml"

    if extracted_model.exists():
        shutil.rmtree(extracted_model)

    with zipfile.ZipFile(model_path / "main.zip", "r") as zip_ref:
        zip_ref.extractall(model_path)
    config_path.write_text(
        "segmenter:\n"
        '  mode: "normal"\n'
        f'  dictionary: "{extracted_model.resolve().as_posix()}"\n',
        encoding="utf-8",
    )

    try:
        yield
    finally:
        if extracted_model.exists():
            shutil.rmtree(extracted_model)


@pytest_asyncio.fixture
async def async_table(tmp_path) -> ldb.table.AsyncTable:
    # Use local random state to avoid affecting other tests
    rng = np.random.RandomState(42)
    local_random = random.Random(42)
    db = await ldb.connect_async(tmp_path)
    vectors = [rng.randn(128) for _ in range(100)]

    text_nouns = ("puppy", "car")
    text2_nouns = ("rabbit", "girl", "monkey")
    verbs = ("runs", "hits", "jumps", "drives", "barfs")
    adv = ("crazily.", "dutifully.", "foolishly.", "merrily.", "occasionally.")
    adj = ("adorable", "clueless", "dirty", "odd", "stupid")
    text = [
        " ".join(
            [
                text_nouns[local_random.randrange(0, len(text_nouns))],
                verbs[local_random.randrange(0, 5)],
                adv[local_random.randrange(0, 5)],
                adj[local_random.randrange(0, 5)],
            ]
        )
        for _ in range(100)
    ]
    text2 = [
        " ".join(
            [
                text2_nouns[local_random.randrange(0, len(text2_nouns))],
                verbs[local_random.randrange(0, 5)],
                adv[local_random.randrange(0, 5)],
                adj[local_random.randrange(0, 5)],
            ]
        )
        for _ in range(100)
    ]
    count = [local_random.randint(1, 10000) for _ in range(100)]
    table = await db.create_table(
        "test",
        data=pa.table(
            {
                "vector": vectors,
                "id": [i % 2 for i in range(100)],
                "text": text,
                "text2": text2,
                "nested": [{"text": t} for t in text],
                "count": count,
            }
        ),
    )
    return table


@pytest.mark.parametrize(
    ("kwargs", "match"),
    [
        (
            {"use_tantivy": True},
            "Tantivy-based FTS has been removed",
        ),
        (
            {"ordering_field_names": ["count"]},
            "ordering_field_names was only supported",
        ),
        (
            {"writer_heap_size": 128},
            "writer_heap_size was only supported",
        ),
    ],
)
def test_reject_removed_tantivy_parameters(table, kwargs, match):
    with pytest.raises(ValueError, match=match):
        table.create_fts_index("text", **kwargs)


def test_reject_legacy_tantivy_index(table):
    path, _, _ = table._get_fts_index_path()
    os.makedirs(path, exist_ok=True)

    with pytest.raises(ValueError, match="Legacy Tantivy FTS index detected"):
        table.search("puppy").limit(5).to_list()

    with pytest.raises(ValueError, match="Legacy Tantivy FTS index detected"):
        table.create_fts_index("text")


@pytest.mark.parametrize("with_position", [True, False])
def test_create_inverted_index(table, with_position):
    with pytest.warns(DeprecationWarning, match="create_fts_index"):
        table.create_fts_index(
            "text",
            with_position=with_position,
            custom_stop_words=["puppy"],
            name="custom_fts_index",
        )
    indices = table.list_indices()
    fts_indices = [i for i in indices if i.index_type == "FTS"]
    assert any(i.name == "custom_fts_index" for i in fts_indices)
    assert fts_indices[0].index_details["custom_stop_words"] == ["puppy"]


@pytest.mark.parametrize("block_size", [128, 256])
def test_create_inverted_index_block_size(table, block_size):
    table.create_index("text", config=FTS(block_size=block_size))

    index = next(index for index in table.list_indices() if index.index_type == "FTS")
    assert index.index_details["block_size"] == block_size
    assert index.index_version == (2 if block_size == 128 else 3)

    results = table.search("puppy").limit(5).to_list()
    assert len(results) == 5


def test_create_inverted_index_rejects_invalid_block_size(table):
    with pytest.raises(ValueError, match="128 or 256"):
        table.create_index("text", config=FTS(block_size=129))


def test_list_element_document_granularity(tmp_path):
    docs_type = pa.list_(pa.struct([pa.field("content", pa.string())]))
    docs = pa.array(
        [
            [
                {"content": "alpha beta"},
                None,
                {"content": ""},
                {"content": "the and"},
                {"content": "alpha beta"},
            ]
        ],
        type=docs_type,
    )
    table = ldb.connect(tmp_path).create_table(
        "list_element_docs", pa.table({"id": [0], "docs": docs})
    )
    row_table = ldb.connect(tmp_path).create_table(
        "row_docs", pa.table({"id": [0], "docs": docs})
    )
    row_table.create_index("docs.content", config=FTS())
    row_result = row_table.search(MatchQuery("alpha", "docs.content")).to_arrow()
    assert row_result.num_rows == 1
    assert "_doc_index" not in row_result.column_names

    granularity = DocumentGranularity.LIST_ELEMENT
    table.create_index(
        "docs.content",
        config=FTS(with_position=True, document_granularity=granularity),
    )
    assert table.list_indices()[0].columns == ["docs.content"]

    def coordinates(query):
        result = table.search(query).limit(10).to_arrow()
        doc_index_type = result.schema.field("_doc_index").type
        assert pa.types.is_list(doc_index_type)
        assert doc_index_type.value_type == pa.uint32()
        return sorted(result["_doc_index"].to_pylist())

    assert coordinates(
        MatchQuery("alpha", "docs.content", document_granularity=granularity)
    ) == [[0], [4]]
    assert coordinates(
        PhraseQuery("alpha beta", "docs.content", document_granularity=granularity)
    ) == [[0], [4]]
    assert coordinates(MatchQuery("alpha", "docs.content")) == [[0], [4]]
    assert FTS().document_granularity is DocumentGranularity.ROW


@pytest.mark.parametrize("return_score", ["relevance", "all"])
@pytest.mark.parametrize(
    "reranker", [RRFReranker, MRRReranker, LinearCombinationReranker]
)
def test_hybrid_search_keeps_best_list_element(tmp_path, reranker, return_score):
    granularity = DocumentGranularity.LIST_ELEMENT
    table = ldb.connect(tmp_path).create_table(
        "docs",
        [
            {"id": 0, "vector": [0.0, 0.0], "docs": ["alpha", "alpha beta gamma"]},
            {"id": 1, "vector": [1.0, 0.0], "docs": ["alpha beta gamma", "alpha"]},
            {"id": 2, "vector": [2.0, 0.0], "docs": ["beta"]},
            {"id": 3, "vector": [9.0, 0.0], "docs": ["alpha beta gamma", "alpha"]},
        ],
    )
    table.create_index("docs", config=FTS(document_granularity=granularity))

    result = (
        table.search(query_type="hybrid")
        .vector([0.0, 0.0])
        .text(MatchQuery("alpha", "docs", document_granularity=granularity))
        .distance_range(upper_bound=5.0)
        .rerank(reranker(return_score=return_score))
        .limit(10)
        .to_arrow()
    )

    # The shorter of two matching elements has the best score. Only the text search
    # finds row 3, and only the vector search finds row 2.
    positions = dict(zip(result["id"].to_pylist(), result["_doc_index"].to_pylist()))
    assert positions == {0: [0], 1: [1], 2: None, 3: [1]}
    assert result.schema.field("_doc_index").nullable

    # The columns don't depend on whether both searches match a row.
    def search(word):
        return (
            table.search(query_type="hybrid")
            .vector([0.0, 0.0])
            .text(MatchQuery(word, "docs", document_granularity=granularity))
            .rerank(reranker(return_score=return_score))
        )

    no_text_match = search("missing").to_arrow()
    no_vector_match = search("alpha").distance_range(lower_bound=100.0).to_arrow()
    assert no_text_match["_doc_index"].to_pylist() == [None] * 4
    assert no_vector_match["_doc_index"].null_count == 0
    for one_sided in (no_text_match, no_vector_match):
        assert len(one_sided) > 0
        assert set(one_sided.schema.names) == set(result.schema.names)
        assert one_sided.schema.field("_doc_index") == result.schema.field("_doc_index")


def test_create_inverted_index_respects_build_memory_limit(table):
    with pytest.raises(ValueError, match="exceeds worker memory limit"):
        table.create_index(
            "text",
            config=FTS(memory_limit=0, num_workers=1),
        )


def test_custom_stop_words_list(table):
    table.create_index(
        "text",
        config=FTS(stem=False, custom_stop_words=["lance"]),
    )

    assert table.list_indices()[0].index_details["custom_stop_words"] == ["lance"]
    tokens = table.tokenize("the lance data", column="text")
    assert [token.text for token in tokens] == ["the", "data"]
    empty_tokens = ldb.tokenize("the lance data", stem=False, custom_stop_words=[])
    assert [token.text for token in empty_tokens] == ["the", "lance", "data"]
    with pytest.raises(TypeError, match=r"'int' object is not an instance of 'str'"):
        ldb.tokenize(
            "the lance data",
            custom_stop_words=["lance", 42],
        )


def test_list_indices_with_missing_fts_files(table):
    # Regression test for https://github.com/lancedb/lancedb/issues/4250
    table.create_fts_index("text")
    table.create_scalar_index("id")

    fts = next(i for i in table.list_indices() if i.index_type == "FTS")
    shutil.rmtree(Path(table.uri) / "_indices" / fts.index_uuid)

    indices = {i.name: i for i in table.list_indices()}
    assert set(indices) == {"text_idx", "id_idx"}
    assert indices["text_idx"].index_type == "FTS"
    assert indices["text_idx"].columns == ["text"]


def test_search_fts(table):
    table.create_fts_index("text")
    results = table.search("puppy").select(["id", "text"]).limit(5).to_list()
    assert len(results) == 5
    assert len(results[0]) == 3  # id, text, _score

    # Default limit of 10
    results = table.search("puppy").select(["id", "text"]).to_list()
    assert len(results) == 10

    # Test with a query
    results = (
        table.search(MatchQuery("puppy", "text"))
        .select(["id", "text"])
        .limit(5)
        .to_list()
    )
    assert len(results) == 5

    # Test boost query
    results = (
        table.search(
            BoostQuery(
                MatchQuery("puppy", "text"),
                MatchQuery("runs", "text"),
            )
        )
        .select(["id", "text"])
        .limit(5)
        .to_list()
    )
    assert len(results) == 5

    # Test multi match query
    table.create_fts_index("text2")
    results = (
        table.search(MultiMatchQuery("puppy", ["text", "text2"]))
        .select(["id", "text"])
        .limit(5)
        .to_list()
    )
    assert len(results) == 5
    assert len(results[0]) == 3  # id, text, _score

    # Test boolean query
    results = (
        table.search(MatchQuery("puppy", "text") & MatchQuery("runs", "text"))
        .select(["id", "text"])
        .limit(5)
        .to_list()
    )
    assert len(results) == 5
    assert len(results[0]) == 3  # id, text, _score
    for r in results:
        assert "puppy" in r["text"]
        assert "runs" in r["text"]


@pytest.mark.asyncio
async def test_fts_select_async(async_table):
    tbl = async_table
    await tbl.create_index("text", config=FTS())
    await tbl.create_index("text2", config=FTS())
    results = (
        await tbl.query()
        .nearest_to_text("puppy")
        .select(["id", "text"])
        .limit(5)
        .to_list()
    )
    assert len(results) == 5
    assert len(results[0]) == 3  # id, text, _score

    # Test with FullTextQuery
    results = (
        await tbl.query()
        .nearest_to_text(MatchQuery("puppy", "text"))
        .select(["id", "text"])
        .limit(5)
        .to_list()
    )
    assert len(results) == 5
    assert len(results[0]) == 3  # id, text, _score

    # Test with BoostQuery
    results = (
        await tbl.query()
        .nearest_to_text(
            BoostQuery(
                MatchQuery("puppy", "text"),
                MatchQuery("runs", "text"),
            )
        )
        .select(["id", "text"])
        .limit(5)
        .to_list()
    )
    assert len(results) == 5
    assert len(results[0]) == 3  # id, text, _score

    # Test with MultiMatchQuery
    results = (
        await tbl.query()
        .nearest_to_text(MultiMatchQuery("puppy", ["text", "text2"]))
        .select(["id", "text"])
        .limit(5)
        .to_list()
    )
    assert len(results) == 5
    assert len(results[0]) == 3  # id, text, _score

    # Test with search() API
    results = (
        await (await tbl.search(MatchQuery("puppy", "text")))
        .select(["id", "text"])
        .limit(5)
        .to_list()
    )
    assert len(results) == 5
    assert len(results[0]) == 3  # id, text, _score


@pytest.mark.asyncio
@pytest.mark.parametrize("query_type", ["auto", "hybrid", "vector"])
async def test_async_search_full_text_query_coerces_query_type(tmp_path, query_type):
    data = [
        {"id": 1, "text": "a puppy runs fast", "text2": "yard", "vector": [1.0, 0.0]},
        {"id": 2, "text": "a puppy sleeps", "text2": "house", "vector": [0.0, 1.0]},
        {"id": 3, "text": "a cat runs fast", "text2": "puppy", "vector": [0.5, 0.5]},
    ]
    sync_db = ldb.connect(tmp_path)
    sync_tbl = sync_db.create_table("items", data)
    sync_tbl.create_index("text", config=FTS())
    sync_tbl.create_index("text2", config=FTS())

    async_db = await ldb.connect_async(tmp_path)
    async_tbl = await async_db.open_table("items")

    queries = [
        MatchQuery("puppy", "text"),
        MatchQuery("puppy", "text") & MatchQuery("runs", "text"),
        MultiMatchQuery("puppy", ["text", "text2"]),
    ]
    for query in queries:
        expected = [
            row["id"]
            for row in sync_tbl.search(query, query_type=query_type)
            .select(["id"])
            .to_list()
        ]
        fts_ids = [
            row["id"]
            for row in await (await async_tbl.search(query, query_type="fts"))
            .select(["id"])
            .to_list()
        ]
        actual = [
            row["id"]
            for row in await (await async_tbl.search(query, query_type=query_type))
            .select(["id"])
            .to_list()
        ]
        assert actual == expected
        assert actual == fts_ids


def test_search_fts_phrase_query(table):
    table.create_fts_index("text", with_position=False)
    with pytest.raises(Exception) as error:
        table.search('"puppy runs"').limit(100).to_list()
    assert "FTS(with_position=True)" in exception_output(error)
    table.create_fts_index("text", with_position=True, replace=True)
    results = table.search("puppy").limit(100).to_list()

    # Test with quotation marks
    phrase_results = table.search('"puppy runs"').limit(100).to_list()
    assert len(results) > len(phrase_results)
    assert len(phrase_results) > 0

    # Test with .phrase_query()
    phrase_results = table.search("puppy runs").phrase_query().limit(100).to_list()
    assert len(results) > len(phrase_results)
    assert len(phrase_results) > 0

    # Test with PhraseQuery()
    phrase_results = (
        table.search(PhraseQuery("puppy runs", "text")).limit(100).to_list()
    )
    assert len(results) > len(phrase_results)
    assert len(phrase_results) > 0


@pytest.mark.asyncio
async def test_search_fts_phrase_query_async(async_table):
    await async_table.create_index("text", config=FTS(with_position=False))
    with pytest.raises(Exception) as error:
        await async_table.query().nearest_to_text('"puppy runs"').to_list()
    assert "FTS(with_position=True)" in exception_output(error)
    with pytest.raises(Exception) as error:
        query = async_table.query().nearest_to_text('"puppy runs"')
        await (await query.to_batches()).read_all()
    assert "FTS(with_position=True)" in exception_output(error)
    await async_table.create_index("text", config=FTS(with_position=True))
    results = await async_table.query().nearest_to_text("puppy").limit(100).to_list()
    phrase_results = (
        await async_table.query().nearest_to_text('"puppy runs"').limit(100).to_list()
    )
    assert len(results) > len(phrase_results)
    assert len(phrase_results) > 0

    # Test with a query
    phrase_results = (
        await async_table.query()
        .nearest_to_text(PhraseQuery("puppy runs", "text"))
        .limit(100)
        .to_list()
    )
    assert len(results) > len(phrase_results)
    assert len(phrase_results) > 0


@pytest.mark.asyncio
@pytest.mark.parametrize("columns", [None, ["text"]])
async def test_phrase_query_to_query_object_async(tmp_path, columns):
    db = await ldb.connect_async(tmp_path)
    table = await db.create_table(
        "phrases", pa.table({"text": ["puppy runs fast", "cat sleeps"]})
    )
    await table.create_index("text", config=FTS(with_position=True))

    query = table.query().nearest_to_text('"puppy runs"', columns=columns)
    phrase = query.to_query_object().full_text_query.query

    expected = (
        PhraseQuery("puppy runs", "text") if columns else PhraseQuery("puppy runs")
    )
    assert phrase == expected
    results = await table.query().nearest_to_text(phrase).to_list()
    assert [row["text"] for row in results] == ["puppy runs fast"]


@pytest.mark.asyncio
@pytest.mark.parametrize("column", [None, "text"])
async def test_phrase_query_object_roundtrip_async(tmp_path, column):
    db = await ldb.connect_async(tmp_path)
    table = await db.create_table(
        "phrases",
        pa.table({"text": ["puppy runs fast", "puppy often runs", "cat sleeps"]}),
    )
    await table.create_index("text", config=FTS(with_position=True))
    phrase = PhraseQuery(
        "puppy runs", column, slop=1, document_granularity=DocumentGranularity.ROW
    )
    query = table.query().nearest_to_text(phrase)

    assert query.to_query_object().full_text_query.query == phrase
    serialized = json.loads(phrase.to_json())["phrase"]
    assert serialized["slop"] == 1
    assert serialized["document_granularity"] == "row"
    assert serialized.get("column") == column
    results = await query.to_list()
    assert sorted(row["text"] for row in results) == [
        "puppy often runs",
        "puppy runs fast",
    ]


def test_search_fts_specify_column(table):
    table.create_fts_index("text")
    table.create_fts_index("text2")

    results = table.search("puppy", fts_columns="text").limit(5).to_list()
    assert len(results) == 5

    results = table.search("rabbit", fts_columns="text2").limit(5).to_list()
    assert len(results) == 5

    try:
        # we can only specify one column for now
        table.search("puppy", fts_columns=["text", "text2"]).limit(5).to_list()
        assert False
    except Exception:
        pass

    try:
        # have to specify a column because we have two fts indices
        table.search("puppy").limit(5).to_list()
        assert False
    except Exception:
        pass


@pytest.mark.asyncio
async def test_search_fts_async(async_table):
    await async_table.create_index("text", config=FTS())
    results = await async_table.query().nearest_to_text("puppy").limit(5).to_list()
    assert len(results) == 5

    expected_count = await async_table.count_rows(
        "count > 5000 and contains(text, 'puppy')"
    )
    expected_count = min(expected_count, 10)

    limited_results_pre_filter = await (
        async_table.query()
        .nearest_to_text("puppy")
        .where("count > 5000")
        .limit(10)
        .to_list()
    )
    assert len(limited_results_pre_filter) == expected_count
    limited_results_post_filter = await (
        async_table.query()
        .nearest_to_text("puppy")
        .where("count > 5000")
        .limit(10)
        .postfilter()
        .to_list()
    )
    assert len(limited_results_post_filter) <= expected_count


@pytest.mark.asyncio
async def test_search_fts_specify_column_async(async_table):
    await async_table.create_index("text", config=FTS())
    await async_table.create_index("text2", config=FTS())

    results = (
        await async_table.query()
        .nearest_to_text("puppy", columns="text")
        .limit(5)
        .to_list()
    )
    assert len(results) == 5

    results = (
        await async_table.query()
        .nearest_to_text("rabbit", columns="text2")
        .limit(5)
        .to_list()
    )
    assert len(results) == 5

    try:
        # we can only specify one column for now
        await (
            async_table.query()
            .nearest_to_text("rabbit", columns="text2")
            .limit(5)
            .to_list()
        )
        assert False
    except Exception:
        pass

    try:
        # have to specify a column because we have two fts indices
        await async_table.query().nearest_to_text("puppy").limit(5).to_list()
        assert False
    except Exception:
        pass


def test_search_order_by_descending(table):
    table.create_fts_index("text")
    rows = (
        table.search("puppy")
        .order_by([ColumnOrdering(column_name="count", ascending=False)])
        .limit(20)
        .select(["text", "count"])
        .to_list()
    )

    for r in rows:
        assert "puppy" in r["text"]
    assert sorted(rows, key=lambda x: x["count"], reverse=True) == rows


def test_search_order_by_ascending(table):
    table.create_fts_index("text")
    rows = (
        table.search("puppy")
        .order_by([ColumnOrdering(column_name="count", ascending=True)])
        .limit(20)
        .select(["text", "count"])
        .to_list()
    )

    for r in rows:
        assert "puppy" in r["text"]
    assert sorted(rows, key=lambda x: x["count"]) == rows


def test_create_index_from_table(tmp_path, table):
    table.create_fts_index("text")
    result = table.search("puppy").limit(5).select(["text"]).to_arrow()
    assert len(result) <= 5
    assert "text" in result.column_names

    # Check whether it can be updated
    table.add(
        [
            {
                "vector": np.random.randn(128),
                "id": 101,
                "text": "gorilla",
                "text2": "gorilla",
                "nested": {"text": "gorilla"},
                "count": 10,
            }
        ]
    )

    with pytest.raises(Exception, match="already exists"):
        table.create_fts_index("text")

    table.create_fts_index("text", replace=True)
    assert len(table.search("gorilla").limit(1).to_arrow()) == 1


def test_create_index_multiple_columns(tmp_path, table):
    with pytest.raises(ValueError, match="Native FTS indexes can only be created"):
        table.create_fts_index(["text", "text2"])


def test_create_index_single_column_list(tmp_path, table):
    table.create_fts_index(["text"])

    indices = table.list_indices()
    assert len(indices) == 1
    assert indices[0].index_type == "FTS"
    assert indices[0].columns == ["text"]


def test_nested_schema(tmp_path, table):
    table.create_fts_index("nested.text", with_position=True)
    indices = table.list_indices()
    assert len(indices) == 1
    assert indices[0].index_type == "FTS"
    assert indices[0].columns == ["nested.text"]

    results = (
        table.search("puppy", query_type="fts", fts_columns="nested.text")
        .limit(5)
        .to_list()
    )
    assert len(results) > 0
    assert all("puppy" in row["nested"]["text"] for row in results)

    results = table.search(MatchQuery("puppy", "nested.text")).limit(5).to_list()
    assert len(results) > 0
    assert all("puppy" in row["nested"]["text"] for row in results)

    phrase_results = (
        table.search(PhraseQuery("puppy runs", "nested.text")).limit(5).to_list()
    )
    assert len(phrase_results) > 0
    assert all("puppy runs" in row["nested"]["text"] for row in phrase_results)

    hybrid_results = (
        table.search(query_type="hybrid", fts_columns="nested.text")
        .vector([0 for _ in range(128)])
        .text("puppy")
        .limit(5)
        .to_list()
    )
    assert len(hybrid_results) > 0


@pytest.mark.asyncio
async def test_nested_schema_async(async_table):
    await async_table.create_index("nested.text", config=FTS(with_position=True))
    indices = await async_table.list_indices()
    assert len(indices) == 1
    assert indices[0].index_type == "FTS"
    assert indices[0].columns == ["nested.text"]

    results = await (
        async_table.query()
        .nearest_to_text("puppy", columns="nested.text")
        .limit(5)
        .to_list()
    )
    assert len(results) > 0
    assert all("puppy" in row["nested"]["text"] for row in results)

    results = await (
        async_table.query()
        .nearest_to_text(MatchQuery("puppy", "nested.text"))
        .limit(5)
        .to_list()
    )
    assert len(results) > 0
    assert all("puppy" in row["nested"]["text"] for row in results)

    phrase_results = await (
        async_table.query()
        .nearest_to_text(PhraseQuery("puppy runs", "nested.text"))
        .limit(5)
        .to_list()
    )
    assert len(phrase_results) > 0
    assert all("puppy runs" in row["nested"]["text"] for row in phrase_results)

    hybrid_results = await (
        async_table.query()
        .nearest_to([0 for _ in range(128)])
        .nearest_to_text("puppy", columns="nested.text")
        .limit(5)
        .to_list()
    )
    assert len(hybrid_results) > 0


def test_nested_schema_rejects_invalid_fts_fields(tmp_path):
    db = ldb.connect(tmp_path)
    data = pa.table(
        {
            "payload": pa.array(
                [
                    {"text": "puppy runs", "count": 1},
                    {"text": "car drives", "count": 2},
                ]
            ),
            "vector": pa.array(
                [[0.1, 0.1], [0.2, 0.2]],
                type=pa.list_(pa.float32(), list_size=2),
            ),
        }
    )
    table = db.create_table("test", data=data)

    with pytest.raises(ValueError, match="FTS index cannot be created.*payload"):
        table.create_fts_index("payload")

    with pytest.raises(ValueError, match="FTS index cannot be created.*count"):
        table.create_fts_index("payload.count")

    with pytest.raises(ValueError, match="Field path `payload.missing` not found"):
        table.create_fts_index("payload.missing")


def test_search_index_with_filter(table):
    table.create_fts_index("text")
    orig_import = __import__

    def import_mock(name, *args):
        if name == "duckdb":
            raise ImportError
        return orig_import(name, *args)

    # no duckdb
    with mock.patch("builtins.__import__", side_effect=import_mock):
        rs = table.search("puppy").where("id=1").limit(10)
        # test schema
        assert rs.to_arrow().drop("_score").schema.equals(table.schema)

        rs = rs.to_list()
        for r in rs:
            assert r["id"] == 1

    # yes duckdb
    rs2 = table.search("puppy").where("id=1").limit(10).to_list()
    for r in rs2:
        assert r["id"] == 1

    assert rs == rs2
    rs = table.search("puppy").where("id=1").with_row_id(True).limit(10).to_list()
    for r in rs:
        assert r["id"] == 1
        assert r["_rowid"] is not None


def test_null_input(table):
    table.add(
        [
            {
                "vector": np.random.randn(128),
                "id": 101,
                "text": None,
                "text2": None,
                "nested": {"text": None},
                "count": 7,
            }
        ]
    )
    table.create_fts_index("text")


def test_syntax(table):
    # https://github.com/lancedb/lancedb/issues/769
    table.create_fts_index("text")
    table.search("they could have been dogs OR").limit(10).to_list()

    # these should work

    # terms queries
    table.search('"they could have been dogs" OR cats').limit(10).to_list()
    table.search("(they AND could) OR (have AND been AND dogs) OR cats").limit(
        10
    ).to_list()

    # phrase queries
    table.create_fts_index("text", with_position=True, replace=True)
    table.search("they could have been dogs OR cats").phrase_query().limit(10).to_list()
    table.search('"they could have been dogs OR cats"').limit(10).to_list()
    table.search('''"the cats OR dogs were not really 'pets' at all"''').limit(
        10
    ).to_list()
    table.search('the cats OR dogs were not really "pets" at all').phrase_query().limit(
        10
    ).to_list()
    table.search('the cats OR dogs were not really "pets" at all').phrase_query().limit(
        10
    ).to_list()


def test_language(mem_db: DBConnection):
    sentences = [
        "Il n'y a que trois routes qui traversent la ville.",
        "Je veux prendre la route vers l'est.",
        "Je te retrouve au café au bout de la route.",
    ]
    data = [{"text": s} for s in sentences]
    table = mem_db.create_table("test", data=data)

    with pytest.raises(ValueError) as e:
        table.create_fts_index("text", language="klingon")

    assert exception_output(e) == (
        "ValueError: LanceDB does not support the requested language: 'klingon'\n"
        "Supported languages: Arabic, Danish, Dutch, English, Finnish, French, "
        "German, Greek, Hungarian, Italian, Norwegian, Portuguese, Romanian, "
        "Russian, Spanish, Swedish, Tamil, Turkish"
    )

    table.create_fts_index(
        "text",
        language="French",
        stem=True,
        ascii_folding=True,
        remove_stop_words=True,
    )

    # Can get "routes" and "route" from the same root
    results = table.search("route", query_type="fts").limit(5).to_list()
    assert len(results) == 3

    # Can find "café", without needing to provide accent
    results = table.search("cafe", query_type="fts").limit(5).to_list()
    assert len(results) == 1

    # Stop words -> no results
    results = table.search("la", query_type="fts").limit(5).to_list()
    assert len(results) == 0


@pytest.mark.parametrize(
    ("language_code", "language", "text"),
    [("nl", "Dutch", "huizen"), ("el", "Greek", "άνθρωποι")],
)
def test_tokenizer_name_accepts_standard_language_codes(
    tmp_path, language_code, language, text
):
    configs = ldb.table.LanceTable.infer_tokenizer_configs(f"{language_code}_stem")
    assert configs["language"] == language
    assert configs["stem"] is True

    table = ldb.connect(tmp_path).create_table("documents", [{"id": 1, "text": text}])

    table.create_fts_index("text", tokenizer_name=f"{language_code}_stem", replace=True)

    assert table.search(text, query_type="fts").to_list()[0]["id"] == 1


def test_create_fts_index_preserves_with_position_with_tokenizer_name(tmp_path):
    from unittest.mock import AsyncMock, MagicMock

    from lancedb.remote.table import RemoteTable

    table = ldb.connect(tmp_path).create_table(
        "phrase_docs", [{"id": 1, "text": "quick brown fox"}]
    )
    table.create_fts_index(
        "text", tokenizer_name="en_stem", with_position=True, replace=True
    )
    results = table.search(PhraseQuery("quick brown", "text")).to_list()
    assert [row["id"] for row in results] == [1]

    # Verify RemoteTable.create_fts_index also forwards with_position=True.
    remote = object.__new__(RemoteTable)
    remote._table = MagicMock()
    remote._table.create_index = AsyncMock(return_value=None)
    remote.create_fts_index(
        "text", tokenizer_name="en_stem", with_position=True, replace=True
    )
    remote._table.create_index.assert_awaited_once()
    config = remote._table.create_index.call_args.kwargs["config"]
    assert config.with_position is True


def test_snippet_generator(mem_db: DBConnection):
    table = mem_db.create_table("docs", data=pa.table({"text": ["Running in cafés"]}))
    table.create_index("text", config=FTS(base_tokenizer="simple", with_position=True))
    text = table.search("run", query_type="fts").to_arrow()["text"][0].as_py()
    generator = table.snippet_generator("text_idx", "run cafe", phrase=True)
    assert generator.snippet(text) is None
    assert generator.snippet("Running cafés & tea") == (
        "<mark>Running</mark> <mark>cafés</mark> &amp; tea"
    )
    assert table.snippet_generator("text_idx", "run", max_chars=7).snippet(text) == (
        "<mark>Running</mark>"
    )


@pytest.mark.parametrize(
    "max_chars, valid",
    [
        (7, True),
        (np.int32(7), True),
        (np.uint32(7), True),
        (np.int64(7), True),
        (True, False),
        (np.bool_(True), False),
        (7.0, False),
        (np.float64(7), False),
        ("7", False),
        (None, False),
        (-1, False),
        (np.int64(-1), False),
        (2**32, False),
        (np.uint64(2**32), False),
    ],
)
def test_snippet_generator_max_chars(mem_db: DBConnection, max_chars, valid):
    table = mem_db.create_table("docs", data=pa.table({"text": ["Running in cafés"]}))
    table.create_index("text", config=FTS(base_tokenizer="simple"))
    if valid:
        generator = table.snippet_generator("text_idx", "run", max_chars=max_chars)
        assert generator.snippet("Running in cafés") == "<mark>Running</mark>"
    else:
        with pytest.raises(
            ValueError, match="max_chars must be an integer between 0 and 4294967295"
        ):
            table.snippet_generator("text_idx", "run", max_chars=max_chars)


def test_tokenize_uses_simple_index_tokenizer(mem_db: DBConnection):
    data = pa.table({"text": ["Running in cafés"], "other": ["Running in cafés"]})
    table = mem_db.create_table("test_tokenize", data=data)
    table.create_index("text", config=FTS(base_tokenizer="simple"))

    tokens = table.tokenize("Running in cafés", column="text")

    assert [(token.text, token.position) for token in tokens] == [
        ("run", 0),
        ("cafe", 2),
    ]


@pytest.mark.parametrize("legacy", [False, True])
@pytest.mark.parametrize(
    ("base_tokenizer", "options", "expected_filters", "expected_tokens"),
    [
        (
            "code",
            {},
            (False, False),
            [("running", 0), ("in", 1), ("cafe", 2)],
        ),
        (
            "code",
            {"stem": None, "remove_stop_words": None},
            (False, False),
            [("running", 0), ("in", 1), ("cafe", 2)],
        ),
        (
            "code",
            {"stem": True},
            (True, False),
            [("run", 0), ("in", 1), ("cafe", 2)],
        ),
        (
            "code",
            {"remove_stop_words": True},
            (False, True),
            [("running", 0), ("cafe", 2)],
        ),
        (
            "code",
            {"stem": True, "remove_stop_words": True},
            (True, True),
            [("run", 0), ("cafe", 2)],
        ),
        (
            "simple",
            {},
            (True, True),
            [("run", 0), ("cafe", 2)],
        ),
        (
            "simple",
            {"stem": False, "remove_stop_words": False},
            (False, False),
            [("running", 0), ("in", 1), ("cafe", 2)],
        ),
    ],
)
def test_fts_tokenizer_filter_defaults(
    mem_db, legacy, base_tokenizer, options, expected_filters, expected_tokens
):
    text = "Running in café"
    table = mem_db.create_table("test_filter_defaults", data=[{"text": text}])
    if legacy:
        with pytest.warns(DeprecationWarning, match="create_fts_index"):
            table.create_fts_index("text", base_tokenizer=base_tokenizer, **options)
    else:
        table.create_index("text", config=FTS(base_tokenizer=base_tokenizer, **options))

    details = table.list_indices()[0].index_details
    assert (details["stem"], details["remove_stop_words"]) == expected_filters
    assert [
        (token.text, token.position) for token in table.tokenize(text, column="text")
    ] == expected_tokens
    assert [
        (token.text, token.position)
        for token in ldb.tokenize(text, base_tokenizer=base_tokenizer, **options)
    ] == expected_tokens
    if base_tokenizer == "code" and not expected_filters[1]:
        assert table.search("in", query_type="fts").to_list()[0]["text"] == text


def test_tokenize_uses_icu_index_tokenizer_by_name(mem_db: DBConnection):
    data = pa.table({"text": ["Hello, こんにちは世界!"]})
    table = mem_db.create_table("test_tokenize_icu", data=data)
    table.create_index(
        "text",
        config=FTS(
            base_tokenizer="icu",
            stem=False,
            remove_stop_words=False,
        ),
        name="text_icu_idx",
    )

    tokens = table.tokenize("Hello, こんにちは世界!", index_name="text_icu_idx")

    assert [(token.text, token.position) for token in tokens] == [
        ("hello", 0),
        ("こんにちは", 1),
        ("世界", 2),
    ]


def test_tokenize_requires_one_selector(mem_db: DBConnection):
    data = pa.table({"text": ["hello world"]})
    table = mem_db.create_table("test_tokenize_selector", data=data)
    table.create_index("text", config=FTS(), name="text_idx")

    with pytest.raises(ValueError, match="Specify exactly one"):
        table.tokenize("hello")

    with pytest.raises(ValueError, match="Specify exactly one"):
        table.tokenize("hello", column="text", index_name="text_idx")


def test_tokenize_requires_fts_index(mem_db: DBConnection):
    data = pa.table({"text": ["hello world"]})
    table = mem_db.create_table("test_tokenize_no_index", data=data)

    with pytest.raises(ValueError, match="does not have a full text search index"):
        table.tokenize("hello", column="text")


@pytest.mark.asyncio
async def test_tokenize_async(async_table):
    await async_table.create_index("text", config=FTS())

    tokens = await async_table.tokenize("Running in cafés", column="text")

    assert [(token.text, token.position) for token in tokens] == [
        ("run", 0),
        ("cafe", 2),
    ]


def test_tokenize_uses_explicit_simple_tokenizer():
    tokens = ldb.tokenize("Running in cafés", base_tokenizer="simple")

    assert [(token.text, token.position) for token in tokens] == [
        ("run", 0),
        ("cafe", 2),
    ]


def test_tokenize_uses_explicit_icu_tokenizer():
    tokens = ldb.tokenize(
        "Hello, こんにちは世界!",
        base_tokenizer="icu",
        stem=False,
        remove_stop_words=False,
    )

    assert [(token.text, token.position) for token in tokens] == [
        ("hello", 0),
        ("こんにちは", 1),
        ("世界", 2),
    ]


def test_fts_on_list(mem_db: DBConnection):
    data = pa.table(
        {
            "text": [
                ["lance database", "the", "search"],
                ["lance database"],
                ["lance", "search"],
                ["database", "search"],
                ["unrelated", "doc"],
            ],
            "vector": [
                [1.0, 2.0, 3.0],
                [4.0, 5.0, 6.0],
                [7.0, 8.0, 9.0],
                [10.0, 11.0, 12.0],
                [13.0, 14.0, 15.0],
            ],
        }
    )
    table = mem_db.create_table("test", data=data)
    table.create_fts_index("text", with_position=True)

    res = table.search("lance").limit(5).to_list()
    assert len(res) == 3

    res = table.search(PhraseQuery("lance database", "text")).limit(5).to_list()
    assert len(res) == 2


@pytest.mark.parametrize(
    "list_type,value_type",
    [(pa.list_, pa.string()), (pa.large_list, pa.large_string())],
)
@pytest.mark.parametrize("keywords", [["needle", "synonym"], ["synonym", "needle"]])
def test_fts_prefilter_on_list_with_bitmap_filter(
    mem_db: DBConnection, list_type, value_type, keywords
):
    # Regression test for https://github.com/lancedb/lancedb/issues/3352:
    # prefiltered FTS on a list column dropped matches when the token was not
    # at the last list position.
    n = 100
    section_types = ["uses" if i == 0 else "other" for i in range(n)]
    kw = [keywords if i == 0 else ["filler", "words"] for i in range(n)]
    data = pa.table(
        {
            "id": list(range(n)),
            "section_type": section_types,
            "keywords": pa.array(kw, type=list_type(value_type)),
        }
    )
    table = mem_db.create_table("test", data=data)
    table.create_scalar_index("section_type", index_type="BITMAP")
    table.create_fts_index("keywords", with_position=True)

    where = "section_type IN ('uses', 'dosage_admin')"
    prefiltered = table.search("needle").where(where).limit(10).to_list()
    postfiltered = (
        table.search("needle").where(where, prefilter=False).limit(10).to_list()
    )
    assert [r["id"] for r in prefiltered] == [0]
    assert [r["id"] for r in postfiltered] == [0]


def test_fts_ngram(mem_db: DBConnection):
    data = pa.table({"text": ["hello world", "lance database", "lance is cool"]})
    table = mem_db.create_table("test", data=data)
    table.create_fts_index("text", base_tokenizer="ngram")

    results = table.search("lan", query_type="fts").limit(10).to_list()
    assert len(results) == 2
    assert set(r["text"] for r in results) == {"lance database", "lance is cool"}

    results = (
        table.search(
            "nce",  # spellchecker:disable-line
            query_type="fts",
        )
        .limit(10)
        .to_list()
    )
    assert len(results) == 2
    assert set(r["text"] for r in results) == {"lance database", "lance is cool"}

    # the default min_ngram_length is 3, so "la" should not match
    results = table.search("la", query_type="fts").limit(10).to_list()
    assert len(results) == 0

    # test setting min_ngram_length and prefix_only
    table.create_fts_index(
        "text",
        base_tokenizer="ngram",
        replace=True,
        ngram_min_length=2,
        prefix_only=True,
    )

    results = table.search("lan", query_type="fts").limit(10).to_list()
    assert len(results) == 2
    assert set(r["text"] for r in results) == {"lance database", "lance is cool"}

    results = (
        table.search(
            "nce",  # spellchecker:disable-line
            query_type="fts",
        )
        .limit(10)
        .to_list()
    )
    assert len(results) == 0

    results = table.search("la", query_type="fts").limit(10).to_list()
    assert len(results) == 2
    assert set(r["text"] for r in results) == {"lance database", "lance is cool"}


def test_fts_jieba_tokenizer(mem_db: DBConnection, language_model_home):
    data = pa.table({"text": ["我们都有光明的前途", "光明的前途"]})
    table = mem_db.create_table("test_jieba", data=data)
    table.create_fts_index(
        "text",
        base_tokenizer="jieba/default",
        stem=False,
        remove_stop_words=False,
        ascii_folding=False,
    )

    results = table.search("我们", query_type="fts").limit(10).to_list()
    assert [row["text"] for row in results] == ["我们都有光明的前途"]


@pytest.mark.skipif(
    sys.platform != "linux", reason="isolates platform directories using XDG"
)
def test_reopened_fts_index_prepares_only_its_own_dictionary(
    tmp_path, language_model_home, monkeypatch
):
    db_path = tmp_path / "db"
    table = ldb.connect(db_path).create_table(
        "docs", pa.table({"en": ["airport"], "zh": ["我们都有光明的前途"]})
    )
    table.create_index("en", config=FTS())
    table.create_index("zh", config=FTS(base_tokenizer="jieba/default"))

    data_home = tmp_path / "reader-data"
    cache_home = tmp_path / "reader-cache"
    cache_home.touch()  # A cache miss will fail before any HTTP request.
    monkeypatch.delenv("LANCE_LANGUAGE_MODEL_HOME")
    monkeypatch.setenv("XDG_DATA_HOME", str(data_home))
    monkeypatch.setenv("XDG_CACHE_HOME", str(cache_home))
    reopened = ldb.connect(db_path, session=ldb.Session()).open_table("docs")
    assert reopened.search("airport", fts_columns="en").to_list()[0]["en"] == "airport"
    with pytest.raises(
        RuntimeError, match="Could not install the jieba/default dictionary"
    ):
        reopened.search("我们", fts_columns="zh").to_list()

    # A manually installed model is usable even with the cache unavailable.
    shutil.copytree(language_model_home, data_home / "lance" / "language_models")
    assert reopened.search("我们", fts_columns="zh").to_list()[0]["en"] == "airport"


def test_fts_jieba_missing_language_model_note(
    mem_db: DBConnection, monkeypatch, tmp_path
):
    missing_root = tmp_path / "missing-language-models"
    monkeypatch.setenv("LANCE_LANGUAGE_MODEL_HOME", str(missing_root))
    table = mem_db.create_table(
        "test_missing_jieba_model",
        data=pa.table({"text": ["我们都有光明的前途"]}),
    )

    with pytest.raises((ValueError, RuntimeError)) as e:
        table.create_fts_index(
            "text",
            base_tokenizer="jieba/default",
            stem=False,
            remove_stop_words=False,
            ascii_folding=False,
        )

    output = exception_output(e)
    assert "Invalid directory path:" in output
    assert "LANCE_LANGUAGE_MODEL_HOME" in output
    assert "jieba/default" in output


@pytest.mark.asyncio
async def test_fts_jieba_missing_language_model_note_async(monkeypatch, tmp_path):
    missing_root = tmp_path / "missing-language-models"
    monkeypatch.setenv("LANCE_LANGUAGE_MODEL_HOME", str(missing_root))
    db = await ldb.connect_async(tmp_path / "async-db")
    table = await db.create_table(
        "test_missing_jieba_model_async",
        data=pa.table({"text": ["我们都有光明的前途"]}),
    )

    with pytest.raises((ValueError, RuntimeError)) as e:
        await table.create_index(
            "text",
            config=FTS(
                base_tokenizer="jieba/default",
                stem=False,
                remove_stop_words=False,
                ascii_folding=False,
            ),
        )

    output = exception_output(e)
    assert "Invalid directory path:" in output
    assert "LANCE_LANGUAGE_MODEL_HOME" in output
    assert "jieba/default" in output


def test_fts_lindera_tokenizer(
    mem_db: DBConnection, language_model_home, lindera_ipadic
):
    data = pa.table({"text": ["成田国際空港", "東京国際空港", "羽田空港"]})
    table = mem_db.create_table("test_lindera", data=data)
    table.create_fts_index(
        "text",
        base_tokenizer="lindera/ipadic",
        stem=False,
        remove_stop_words=False,
        ascii_folding=False,
    )

    results = table.search("成田", query_type="fts").limit(10).to_list()
    assert [row["text"] for row in results] == ["成田国際空港"]


@pytest.mark.parametrize("fuzziness", [None, 0, 1, 2])
def test_match_query_fuzziness_to_json(fuzziness):
    query = MatchQuery("puppy", "text", fuzziness=fuzziness)

    assert query.fuzziness == fuzziness
    assert json.loads(query.to_json())["match"]["fuzziness"] == fuzziness


@pytest.mark.parametrize(
    "options, expected",
    [
        pytest.param({}, ["ab"], id="default-exact"),
        pytest.param({"fuzziness": 0}, ["ab"], id="explicit-exact"),
        pytest.param({"fuzziness": None}, ["ab"], id="automatic"),
        pytest.param({"fuzziness": 1}, ["ab", "ac"], id="one-edit"),
        pytest.param({"fuzziness": 2}, ["ab", "ac", "zz"], id="two-edits"),
    ],
)
def test_match_query_fuzziness_search(tmp_db, options, expected):
    # Automatic fuzziness is zero for two-character terms.
    table = tmp_db.create_table("fuzzy", pa.table({"text": ["ab", "ac", "zz"]}))
    table.create_index("text", config=FTS(stem=False, remove_stop_words=False))

    results = table.search(MatchQuery("ab", "text", **options)).to_list()

    assert sorted(row["text"] for row in results) == sorted(expected)


@pytest.mark.parametrize(
    "operator,combined_ids,multi_match_ids",
    [
        # Combined fields treat the columns as one field, so AND also matches
        # row 0, where "john" is in the title and "smith" is in the body.
        (FullTextOperator.AND, {0, 1}, {1}),
        (FullTextOperator.OR, {0, 1, 2}, {0, 1, 2}),
    ],
)
def test_combined_fields_query(mem_db, operator, combined_ids, multi_match_ids):
    table = mem_db.create_table(
        "people",
        pa.table(
            {
                "id": [0, 1, 2],
                "title": ["john", "john smith", "john"],
                "body": ["smith", "foo", "alice"],
            }
        ),
    )
    table.create_index("title", config=FTS())
    table.create_index("body", config=FTS())

    def ids(query):
        return {row["id"] for row in table.search(query).select(["id"]).to_list()}

    combined = CombinedFieldsQuery("john smith", ["title", "body"], operator=operator)
    multi_match = MultiMatchQuery("john smith", ["title", "body"], operator=operator)
    assert ids(combined) == combined_ids
    assert ids(multi_match) == multi_match_ids


def test_combined_fields_query_boosts(mem_db):
    table = mem_db.create_table(
        "docs", pa.table({"title": ["hello"], "body": ["world"]})
    )
    table.create_index("title", config=FTS())
    table.create_index("body", config=FTS())

    results = table.search(
        CombinedFieldsQuery("hello", ["title", "body"], boosts=[1.5, 1.0])
    ).to_list()
    assert len(results) == 1

    # Each weight must be at least 1, and there must be one per column.
    with pytest.raises(ValueError, match="boost"):
        table.search(
            CombinedFieldsQuery("hello", ["title", "body"], boosts=[0.5, 1.0])
        ).to_list()
    with pytest.raises(ValueError, match="boosts"):
        table.search(
            CombinedFieldsQuery("hello", ["title", "body"], boosts=[1.0])
        ).to_list()


@pytest.mark.asyncio
async def test_combined_fields_query_round_trip(mem_db_async):
    table = await mem_db_async.create_table(
        "docs", pa.table({"title": ["hello"], "body": ["world"]})
    )
    query = CombinedFieldsQuery(
        "hello world",
        ["title", "body"],
        boosts=[2.0, 1.0],
        operator=FullTextOperator.AND,
    )

    query_obj = table.query().nearest_to_text(query).to_query_object()

    assert query_obj.full_text_query.query == query


@pytest.mark.asyncio
async def test_combined_fields_query_nested_round_trip(mem_db_async):
    table = await mem_db_async.create_table(
        "docs", pa.table({"title": ["hello"], "body": ["world"]})
    )
    query = BooleanQuery(
        [
            (
                Occur.MUST,
                CombinedFieldsQuery(
                    "hello world",
                    ["title", "body"],
                    boosts=[2.0, 1.0],
                    operator=FullTextOperator.AND,
                ),
            ),
            (Occur.MUST_NOT, MatchQuery("draft", "body")),
        ]
    )

    query_obj = table.query().nearest_to_text(query).to_query_object()

    assert query_obj.full_text_query.query == query


def test_fts_query_to_json():
    """Test that FTS query to_json() produces valid JSON strings with exact format."""

    # Test MatchQuery - basic
    match_query = MatchQuery("hello world", "text")
    json_str = match_query.to_json()
    expected = (
        '{"match":{"column":"text","terms":"hello world","boost":1.0,'
        '"fuzziness":0,"max_expansions":50,"operator":"Or","prefix_length":0}}'
    )
    assert json_str == expected

    # Test MatchQuery with list-element document granularity
    match_query = MatchQuery(
        "hello world",
        "text",
        document_granularity=DocumentGranularity.LIST_ELEMENT,
    )
    json_str = match_query.to_json()
    expected = (
        '{"match":{"column":"text","terms":"hello world","boost":1.0,'
        '"fuzziness":0,"max_expansions":50,"operator":"Or","prefix_length":0,'
        '"document_granularity":"list_element"}}'
    )
    assert json_str == expected

    # Test MatchQuery with options
    match_query = MatchQuery("puppy", "text", fuzziness=2, boost=1.5, prefix_length=3)
    json_str = match_query.to_json()
    expected = (
        '{"match":{"column":"text","terms":"puppy","boost":1.5,"fuzziness":2,'
        '"max_expansions":50,"operator":"Or","prefix_length":3}}'
    )
    assert json_str == expected

    # Test PhraseQuery with list-element document granularity
    phrase_query = PhraseQuery(
        "quick brown fox",
        "title",
        document_granularity=DocumentGranularity.LIST_ELEMENT,
    )
    json_str = phrase_query.to_json()
    expected = (
        '{"phrase":{"column":"title","terms":"quick brown fox","slop":0,'
        '"document_granularity":"list_element"}}'
    )
    assert json_str == expected

    # Test PhraseQuery
    phrase_query = PhraseQuery("quick brown fox", "title")
    json_str = phrase_query.to_json()
    expected = '{"phrase":{"column":"title","terms":"quick brown fox","slop":0}}'
    assert json_str == expected

    # Test PhraseQuery with slop
    phrase_query = PhraseQuery("quick brown", "title", slop=2)
    json_str = phrase_query.to_json()
    expected = '{"phrase":{"column":"title","terms":"quick brown","slop":2}}'
    assert json_str == expected

    # Test BooleanQuery with MUST
    must_query = BooleanQuery(
        [
            (Occur.MUST, MatchQuery("puppy", "text")),
            (Occur.MUST, MatchQuery("runs", "text")),
        ]
    )
    json_str = must_query.to_json()
    expected = (
        '{"boolean":{"should":[],"must":[{"match":{"column":"text","terms":"puppy",'
        '"boost":1.0,"fuzziness":0,"max_expansions":50,"operator":"Or",'
        '"prefix_length":0}},{"match":{"column":"text","terms":"runs","boost":1.0,'
        '"fuzziness":0,"max_expansions":50,"operator":"Or","prefix_length":0}}],'
        '"must_not":[]}}'
    )
    assert json_str == expected

    # Test BooleanQuery with SHOULD
    should_query = BooleanQuery(
        [
            (Occur.SHOULD, MatchQuery("cat", "text")),
            (Occur.SHOULD, MatchQuery("dog", "text")),
        ]
    )
    json_str = should_query.to_json()
    expected = (
        '{"boolean":{"should":[{"match":{"column":"text","terms":"cat","boost":1.0,'
        '"fuzziness":0,"max_expansions":50,"operator":"Or","prefix_length":0}},'
        '{"match":{"column":"text","terms":"dog","boost":1.0,"fuzziness":0,'
        '"max_expansions":50,"operator":"Or","prefix_length":0}}],"must":[],'
        '"must_not":[]}}'
    )
    assert json_str == expected

    # Test BooleanQuery with MUST_NOT
    must_not_query = BooleanQuery(
        [
            (Occur.MUST, MatchQuery("puppy", "text")),
            (Occur.MUST_NOT, MatchQuery("training", "text")),
        ]
    )
    json_str = must_not_query.to_json()
    expected = (
        '{"boolean":{"should":[],"must":[{"match":{"column":"text","terms":"puppy",'
        '"boost":1.0,"fuzziness":0,"max_expansions":50,"operator":"Or",'
        '"prefix_length":0}}],"must_not":[{"match":{"column":"text",'
        '"terms":"training","boost":1.0,"fuzziness":0,"max_expansions":50,'
        '"operator":"Or","prefix_length":0}}]}}'
    )
    assert json_str == expected

    # Test BoostQuery
    positive = MatchQuery("puppy", "text")
    negative = MatchQuery("training", "text")
    boost_query = BoostQuery(positive, negative, negative_boost=0.3)
    json_str = boost_query.to_json()
    expected = (
        '{"boost":{"positive":{"match":{"column":"text","terms":"puppy",'
        '"boost":1.0,"fuzziness":0,"max_expansions":50,"operator":"Or",'
        '"prefix_length":0}},"negative":{"match":{"column":"text",'
        '"terms":"training","boost":1.0,"fuzziness":0,"max_expansions":50,'
        '"operator":"Or","prefix_length":0}},"negative_boost":0.3}}'
    )
    assert json_str == expected

    # Test MultiMatchQuery
    multi_match = MultiMatchQuery("python", ["tags", "title"])
    json_str = multi_match.to_json()
    expected = (
        '{"multi_match":{"query":"python","columns":["tags","title"],'
        '"boost":[1.0,1.0],"match_queries":[{"column":"tags","terms":"python",'
        '"boost":1.0,"fuzziness":0,"max_expansions":50,"operator":"Or",'
        '"prefix_length":0},{"column":"title","terms":"python","boost":1.0,'
        '"fuzziness":0,"max_expansions":50,"operator":"Or","prefix_length":0}]}}'
    )
    assert json_str == expected

    # Test CombinedFieldsQuery
    combined_fields = CombinedFieldsQuery(
        "python", ["tags", "title"], boosts=[2.0, 1.0], operator=FullTextOperator.AND
    )
    json_str = combined_fields.to_json()
    expected = (
        '{"combined_fields":{"query":"python","columns":["tags","title"],'
        '"boost":[2.0,1.0],"operator":"And"}}'
    )
    assert json_str == expected

    # Test complex nested BooleanQuery
    inner1 = BooleanQuery(
        [
            (Occur.MUST, MatchQuery("python", "tags")),
            (Occur.MUST, MatchQuery("tutorial", "title")),
        ]
    )
    inner2 = BooleanQuery(
        [
            (Occur.MUST, MatchQuery("rust", "tags")),
            (Occur.MUST, MatchQuery("guide", "title")),
        ]
    )
    complex_query = BooleanQuery(
        [
            (Occur.SHOULD, inner1),
            (Occur.SHOULD, inner2),
        ]
    )
    json_str = complex_query.to_json()
    expected = (
        '{"boolean":{"should":[{"boolean":{"should":[],"must":[{"match":'
        '{"column":"tags","terms":"python","boost":1.0,"fuzziness":0,'
        '"max_expansions":50,"operator":"Or","prefix_length":0}},{"match":'
        '{"column":"title","terms":"tutorial","boost":1.0,"fuzziness":0,'
        '"max_expansions":50,"operator":"Or","prefix_length":0}}],"must_not":[]}}'
        ',{"boolean":{"should":[],"must":[{"match":{"column":"tags",'
        '"terms":"rust","boost":1.0,"fuzziness":0,"max_expansions":50,'
        '"operator":"Or","prefix_length":0}},{"match":{"column":"title",'
        '"terms":"guide","boost":1.0,"fuzziness":0,"max_expansions":50,'
        '"operator":"Or","prefix_length":0}}],"must_not":[]}}],"must":[],'
        '"must_not":[]}}'
    )
    assert json_str == expected


def test_fts_phrase_query_is_preserved_in_query_object():
    query = LanceFtsQueryBuilder(mock.Mock(), "puppy runs").phrase_query()

    query_object = query.to_query_object()

    assert query_object.full_text_query.query == PhraseQuery("puppy runs")


def test_fts_phrase_query_execution_preserves_user_text():
    table = mock.Mock()
    table.schema = pa.schema([])
    # to_arrow() collects through the eager path; keep a real Table so the
    # reranker still receives and returns the real result contract.
    table._execute_arrow.return_value = pa.table({"text": ["result"]})

    class CapturingReranker:
        score = "relevance"

        def __init__(self):
            self.queries = []

        def rerank_fts(self, query, results):
            self.queries.append(query)
            return results.append_column("_relevance_score", [[1.0]])

    reranker = CapturingReranker()
    query = (
        LanceFtsQueryBuilder(table, "puppy runs")
        .phrase_query()
        .with_row_id(False)
        .rerank(reranker)
    )

    query.to_arrow()

    backend_query = table._execute_arrow.call_args.args[0]
    assert (
        backend_query.full_text_query.query,
        reranker.queries,
        query._query,
    ) == (PhraseQuery("puppy runs"), ["puppy runs"], "puppy runs")


def test_fts_phrase_query_false_preserves_string():
    query = LanceFtsQueryBuilder(mock.Mock(), "puppy runs").phrase_query(False)

    query_object = query.to_query_object()

    assert query_object.full_text_query.query == "puppy runs"


def test_fts_phrase_query_preserves_fully_quoted_string():
    query = LanceFtsQueryBuilder(mock.Mock(), '"puppy runs"').phrase_query()

    query_object = query.to_query_object()

    assert query_object.full_text_query.query == PhraseQuery("puppy runs")


def test_fts_phrase_query_preserves_internal_quotes_as_structured_phrase():
    query = LanceFtsQueryBuilder(mock.Mock(), '"puppy" "runs"').phrase_query()

    query_object = query.to_query_object()

    assert query_object.full_text_query.query == PhraseQuery('"puppy" "runs"')


def test_fts_phrase_query_preserves_structured_phrase_query():
    phrase_query = PhraseQuery("puppy runs", "text")
    query = LanceFtsQueryBuilder(mock.Mock(), phrase_query).phrase_query()

    query_object = query.to_query_object()

    assert query_object.full_text_query.query == phrase_query


def test_fts_phrase_query_rejects_other_structured_queries():
    query = LanceFtsQueryBuilder(
        mock.Mock(), MatchQuery("puppy", "text")
    ).phrase_query()

    with pytest.raises(
        TypeError,
        match=r"phrase_query\(\) requires a string or PhraseQuery, got MatchQuery",
    ):
        query.to_query_object()


def test_fts_fast_search(table):
    table.create_fts_index("text")

    # Insert some unindexed data
    table.add(
        [
            {
                "text": "xyz",
                "vector": [0 for _ in range(128)],
                "id": 101,
                "text2": "xyz",
                "nested": {"text": "xyz"},
                "count": 10,
            }
        ]
    )

    # Without fast_search, the query object should not have fast_search set
    builder = table.search("xyz", query_type="fts").limit(10)
    query = builder.to_query_object()
    assert query.fast_search is None

    # With fast_search, the query object should have fast_search=True
    builder = table.search("xyz", query_type="fts").fast_search().limit(10)
    query = builder.to_query_object()
    assert query.fast_search is True

    # fast_search should be chainable with other methods
    builder = (
        table.search("xyz", query_type="fts").fast_search().select(["text"]).limit(5)
    )
    query = builder.to_query_object()
    assert query.fast_search is True
    assert query.limit == 5
    assert query.columns == ["text"]

    # fast_search should be enabled by keyword argument too
    query = LanceFtsQueryBuilder(table, "xyz", fast_search=True).to_query_object()
    assert query.fast_search is True

    # Verify it executes without error and skips unindexed data
    results = table.search("xyz", query_type="fts").fast_search().limit(5).to_list()
    assert len(results) == 0

    # Update index and verify it returns results
    table.optimize()
    results = table.search("xyz", query_type="fts").fast_search().limit(5).to_list()
    assert len(results) > 0


@pytest.mark.asyncio
async def test_fts_fast_search_async(async_table):
    await async_table.create_index("text", config=FTS())

    # Insert some unindexed data
    await async_table.add(
        [
            {
                "text": "xyz",
                "vector": [0 for _ in range(128)],
                "id": 101,
                "text2": "xyz",
                "nested": {"text": "xyz"},
                "count": 10,
            }
        ]
    )

    # Without fast_search, should return results
    results = await async_table.query().nearest_to_text("xyz").limit(5).to_list()
    assert len(results) > 0

    # With fast_search, should return no results data unindexed
    fast_results = (
        await async_table.query()
        .nearest_to_text("xyz")
        .fast_search()
        .limit(5)
        .to_list()
    )
    assert len(fast_results) == 0

    # Update index and verify it returns results
    await async_table.optimize()

    fast_results = (
        await async_table.query()
        .nearest_to_text("xyz")
        .fast_search()
        .limit(5)
        .to_list()
    )
    assert len(fast_results) > 0

    # fast_search should be chainable with other methods
    results = (
        await async_table.query()
        .nearest_to_text("xyz")
        .fast_search()
        .select(["text"])
        .limit(5)
        .to_list()
    )
    assert len(results) > 0


CODE_TEXT = "parseHTTPRequest user_id utf8"


def _token_texts(tokens):
    return [token.text for token in tokens]


def test_tokenize_code_analyzer_flags():
    default = _token_texts(ldb.tokenize(CODE_TEXT, analyzer="code"))
    assert default == _token_texts(ldb.tokenize(CODE_TEXT, base_tokenizer="code"))

    no_split = _token_texts(
        ldb.tokenize(CODE_TEXT, analyzer="code", split_identifiers=False)
    )
    split = _token_texts(
        ldb.tokenize(CODE_TEXT, analyzer="code", split_identifiers=True)
    )
    assert "parsehttprequest" in no_split
    assert "parse" not in no_split
    assert {"parse", "http", "request", "user", "id"} <= set(split)

    numerics = _token_texts(
        ldb.tokenize(
            CODE_TEXT,
            analyzer="code",
            split_identifiers=True,
            split_on_numerics=True,
        )
    )
    no_numerics = _token_texts(
        ldb.tokenize(
            CODE_TEXT,
            analyzer="code",
            split_identifiers=True,
            split_on_numerics=False,
        )
    )
    assert "utf" in numerics and "8" in numerics
    assert "utf8" in no_numerics

    operators = _token_texts(
        ldb.tokenize("a::b -> c != d", analyzer="code", index_operators=True)
    )
    plain = _token_texts(
        ldb.tokenize("a::b -> c != d", analyzer="code", index_operators=False)
    )
    assert {"::", "->", "!="} <= set(operators)
    assert not {"::", "->", "!="} & set(plain)


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [
        ({"analyzer": "code", "base_tokenizer": "ngram"}, "requires base_tokenizer"),
        ({"analyzer": "text", "base_tokenizer": "code"}, "requires analyzer='code'"),
        ({"analyzer": "java"}, "analyzer must be"),
        ({"split_identifiers": True}, "require analyzer='code'"),
        ({"base_tokenizer": "raw", "index_operators": True}, "require analyzer='code'"),
    ],
)
def test_code_analyzer_options_are_validated(mem_db, kwargs, message):
    with pytest.raises(ValueError, match=message):
        ldb.tokenize(CODE_TEXT, **kwargs)

    table = mem_db.create_table("t", data=[{"text": CODE_TEXT}])
    with pytest.raises(ValueError, match=message):
        table.create_index("text", config=FTS(**kwargs))


def test_code_analyzer_flags_false_are_allowed_for_text(mem_db):
    tokens = ldb.tokenize("Running in cafés", split_identifiers=False)
    assert _token_texts(tokens) == ["run", "cafe"]


def test_fts_code_analyzer_index_matches_subwords(mem_db):
    table = mem_db.create_table(
        "code",
        data=[{"text": "def parseHTTPRequest(user_id): pass"}, {"text": "unrelated"}],
    )
    table.create_index(
        "text",
        config=FTS(analyzer="code", split_identifiers=True, preserve_original=True),
    )

    details = table.list_indices()[0].index_details
    assert details["base_tokenizer"] == "code"
    assert details["split_identifiers"] is True
    assert details["preserve_original"] is True

    for query in ["http", "request", "parseHTTPRequest"]:
        rows = table.search(query, query_type="fts").to_list()
        assert [row["text"] for row in rows] == ["def parseHTTPRequest(user_id): pass"]


def test_fts_code_analyzer_without_splitting_does_not_match_subwords(mem_db):
    table = mem_db.create_table(
        "code", data=[{"text": "def parseHTTPRequest(user_id): pass"}]
    )
    table.create_index("text", config=FTS(analyzer="code", split_identifiers=False))

    assert table.search("request", query_type="fts").to_list() == []
    assert len(table.search("parseHTTPRequest", query_type="fts").to_list()) == 1


@pytest.mark.asyncio
async def test_async_fts_code_analyzer(mem_db_async):
    table = await mem_db_async.create_table(
        "code", data=[{"text": "def parseHTTPRequest(user_id): pass"}]
    )
    await table.create_index(
        "text", config=FTS(analyzer="code", split_identifiers=True)
    )

    rows = await table.query().nearest_to_text("http").to_list()
    assert len(rows) == 1


@pytest.mark.parametrize("indexed", [False, True])
@pytest.mark.parametrize("operator,expected", [(None, 25), ("OR", 25), ("AND", 15)])
def test_simple_fts_operator_and_count(tmp_path, indexed, operator, expected):
    db = ldb.connect(tmp_path)
    table = db.create_table(
        "matches",
        pa.table(
            {
                "id": list(range(30)),
                "text": ["gripper closed"] * 15
                + ["gripper open"] * 10
                + ["camera ready"] * 5,
            }
        ),
    )
    if indexed:
        table.create_index("text", config=FTS())
    kwargs = {"fts_columns": "text"}
    if operator is not None:
        kwargs["operator"] = operator
    query = table.search("gripper closed", query_type="fts", **kwargs)
    assert query.count_rows() == expected
    assert len(query.limit(100).to_list()) == expected
    assert (
        table.search("gripper closed", query_type="fts", fts_columns="text")
        .operator("AND")
        .count_rows()
        == 15
    )
    if operator is not None:
        assert query.to_query_object().full_text_query.operator == operator
    query.where("id >= 5", prefilter=False).select(["id"]).limit(2).offset(1)
    before = query.to_query_object()
    assert query.count_rows() == expected - 5
    assert query.to_query_object() == before
    assert len(query.to_list()) <= 2
    assert (
        table.search("absent", query_type="fts", fts_columns="text").count_rows() == 0
    )
    assert (
        table.search(MatchQuery("gripper closed", "text", operator="AND")).count_rows()
        == 15
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("indexed", [False, True])
@pytest.mark.parametrize("operator,expected", [(None, 25), ("OR", 25), ("AND", 15)])
async def test_simple_fts_operator_and_count_async(
    tmp_path, indexed, operator, expected
):
    db = await ldb.connect_async(tmp_path)
    table = await db.create_table(
        "matches",
        pa.table(
            {
                "id": list(range(30)),
                "text": ["gripper closed"] * 15
                + ["gripper open"] * 10
                + ["camera ready"] * 5,
            }
        ),
    )
    if indexed:
        await table.create_index("text", config=FTS())
    query = await table.search(
        "gripper closed", query_type="fts", fts_columns="text", operator=operator
    )
    assert await query.count_rows() == expected
    assert len(await query.limit(100).to_list()) == expected
    query.where("id >= 5").postfilter().select(["id"]).limit(2).offset(1)
    before = query.to_query_object()
    assert await query.count_rows() == expected - 5
    assert query.to_query_object() == before
    direct = table.query().nearest_to_text(
        "gripper closed", columns="text", operator="AND"
    )
    assert await direct.count_rows() == 15
    assert direct.to_query_object().full_text_query.query.operator == "AND"
    assert (
        await table.query().nearest_to_text("absent", columns="text").count_rows() == 0
    )


def test_fts_count_rows_ignores_pagination(tmp_path):
    db = ldb.connect(tmp_path)
    table = db.create_table(
        "matches",
        pa.table(
            {
                "id": list(range(10)),
                "text": ["alpha beta"] * 6 + ["gamma delta"] * 4,
            }
        ),
    )
    table.create_index("text", config=FTS())

    query = (
        table.search("alpha", query_type="fts", fts_columns="text")
        .where("id >= 2")
        .paginate(2, page_token="tok", max_results=3)
    )
    before = query.to_query_object()
    assert query.count_rows() == 4
    assert query.to_query_object() == before

    assert (
        table.search("alpha", query_type="fts", fts_columns="text")
        .page_token("tok")
        .count_rows()
        == 6
    )
    assert (
        table.search("alpha", query_type="fts", fts_columns="text")
        .max_results(2)
        .count_rows()
        == 6
    )


@pytest.mark.asyncio
async def test_fts_count_rows_ignores_pagination_async(tmp_path):
    db = await ldb.connect_async(tmp_path)
    table = await db.create_table(
        "matches",
        pa.table(
            {
                "id": list(range(10)),
                "text": ["alpha beta"] * 6 + ["gamma delta"] * 4,
            }
        ),
    )
    await table.create_index("text", config=FTS())

    query = (
        table.query()
        .nearest_to_text("alpha", columns="text")
        .where("id >= 2")
        .paginate(2, page_token="tok", max_results=3)
    )
    before = query.to_query_object()
    assert await query.count_rows() == 4
    assert query.to_query_object() == before

    prefixed = (
        table.query()
        .paginate(2, page_token="tok", max_results=3)
        .nearest_to_text("alpha", columns="text")
    )
    before_prefixed = prefixed.to_query_object()
    assert await prefixed.count_rows() == 6
    assert prefixed.to_query_object() == before_prefixed

    assert (
        await table.query()
        .nearest_to_text("alpha", columns="text")
        .page_token("tok")
        .count_rows()
        == 6
    )
    assert (
        await table.query()
        .nearest_to_text("alpha", columns="text")
        .max_results(2)
        .count_rows()
        == 6
    )


@pytest.mark.parametrize("with_position", [False, True])
@pytest.mark.parametrize(
    "query", ['"gripper closed"', PhraseQuery("gripper closed", "text")]
)
def test_fts_phrase_count_positions(tmp_path, with_position, query):
    table = ldb.connect(tmp_path).create_table(
        "phrases", pa.table({"text": ["gripper closed", "gripper often closed"]})
    )
    table.create_index("text", config=FTS(with_position=with_position))
    search = table.search(query, query_type="fts")
    if with_position:
        assert search.count_rows() == 1
        assert len(search.to_list()) == 1
        assert (
            table.search("gripper closed", query_type="fts", operator="AND")
            .phrase_query()
            .count_rows()
            == 1
        )
    else:
        with pytest.raises(Exception) as error:
            search.count_rows()
        assert "FTS(with_position=True)" in exception_output(error)


@pytest.mark.asyncio
async def test_fts_to_batches_reads_on_demand_async(tmp_path, monkeypatch):
    db = await ldb.connect_async(tmp_path)
    table = await db.create_table(
        "docs",
        pa.table({"id": range(100), "text": ["puppy" + " x" * i for i in range(100)]}),
    )
    await table.create_index("text", config=FTS(with_position=False))
    query = table.query().nearest_to_text("puppy").limit(100)
    expected = await query.to_arrow()

    native_reads = []
    read = AsyncRecordBatchReader.__anext__

    async def counting_read(reader):
        batch = await read(reader)
        if isinstance(reader._inner, RecordBatchStream):
            native_reads.append(batch.num_rows)
        return batch

    monkeypatch.setattr(AsyncRecordBatchReader, "__anext__", counting_read)
    reader = await query.to_batches(max_batch_length=10)
    assert native_reads == []
    batches = [await reader.__anext__()]
    assert native_reads == [10]
    batches += await reader.read_all()

    assert [batch.num_rows for batch in batches] == [10] * 10
    assert pa.Table.from_batches(batches, schema=reader.schema).equals(expected)


@pytest.mark.asyncio
@pytest.mark.parametrize("with_position", [False, True])
@pytest.mark.parametrize(
    "query", ['"gripper closed"', PhraseQuery("gripper closed", "text")]
)
async def test_fts_phrase_count_positions_async(tmp_path, with_position, query):
    db = await ldb.connect_async(tmp_path)
    table = await db.create_table(
        "phrases", pa.table({"text": ["gripper closed", "gripper often closed"]})
    )
    await table.create_index("text", config=FTS(with_position=with_position))
    search = table.query().nearest_to_text(query)
    if with_position:
        assert await search.count_rows() == 1
        assert len(await search.to_list()) == 1
    else:
        with pytest.raises(Exception) as error:
            await search.count_rows()
        assert "FTS(with_position=True)" in exception_output(error)


def test_fts_operator_rejects_invalid_queries(table):
    with pytest.raises(ValueError):
        table.search("gripper", query_type="fts", operator="XOR")
    for query in [None, [1.0, 2.0], MatchQuery("gripper", "text")]:
        with pytest.raises(
            ValueError, match="operator requires a string full-text query"
        ):
            table.search(query, operator="AND")
    with pytest.raises(ValueError, match="operator requires a string full-text query"):
        FullTextSearchQuery(query=MatchQuery("gripper"), operator="AND")


@pytest.mark.asyncio
async def test_fts_operator_rejects_invalid_queries_async(async_table):
    with pytest.raises(ValueError):
        await async_table.search("gripper", query_type="fts", operator="XOR")
    for query in [None, [1.0, 2.0], MatchQuery("gripper", "text")]:
        with pytest.raises(
            ValueError, match="operator requires a string full-text query"
        ):
            await async_table.search(query, operator="AND")
        with pytest.raises(ValueError):
            async_table.query().nearest_to_text(query, operator="AND")


def test_fts_count_fast_search(tmp_path):
    table = ldb.connect(tmp_path).create_table(
        "matches", pa.table({"text": ["gripper closed"] * 15})
    )
    table.create_index("text", config=FTS())
    table.add(pa.table({"text": ["gripper closed"] * 5}))
    assert table.search("gripper", query_type="fts").count_rows() == 20
    assert table.search("gripper", query_type="fts").fast_search().count_rows() == 15


def test_structured_fts_query_respects_columns_single_index(tmp_path):
    db = ldb.connect(tmp_path)
    table = db.create_table(
        "single_idx",
        [{"id": 1, "title": "apple pie", "body": "banana split"}],
    )
    table.create_index("title", config=FTS(with_position=True))

    mq = MatchQuery("apple")
    assert table.search(mq, fts_columns="body").to_list() == []
    assert mq.column is None
    assert [r["id"] for r in table.search(mq, fts_columns="title").to_list()] == [1]

    pq = PhraseQuery("apple pie")
    assert table.search(pq, fts_columns="body").to_list() == []
    assert pq.column is None
    assert [r["id"] for r in table.search(pq, fts_columns="title").to_list()] == [1]


@pytest.mark.asyncio
async def test_structured_fts_query_respects_columns_async_and_hybrid(tmp_path):
    db = await ldb.connect_async(tmp_path)
    table = await db.create_table(
        "multi_idx",
        [
            {
                "id": 1,
                "vector": [0.0, 0.0],
                "title": "apple pie",
                "body": "banana split",
            },
            {
                "id": 2,
                "vector": [0.0, 0.0],
                "title": "banana split",
                "body": "apple pie",
            },
        ],
    )
    await table.create_index("title", config=FTS(with_position=True))
    await table.create_index("body", config=FTS(with_position=True))

    # MatchQuery binds single column without mutating caller object
    mq = MatchQuery("apple")
    title_hits = await table.query().nearest_to_text(mq, columns="title").to_list()
    body_hits = await table.query().nearest_to_text(mq, columns="body").to_list()
    assert [r["id"] for r in title_hits] == [1]
    assert [r["id"] for r in body_hits] == [2]
    assert mq.column is None

    # MatchQuery binds multiple columns (both default and fuzzy variants)
    both_hits = (
        await table.query().nearest_to_text(mq, columns=["title", "body"]).to_list()
    )
    assert sorted(r["id"] for r in both_hits) == [1, 2]

    fuzzy_mq = MatchQuery("aple", fuzziness=2)
    fuzzy_hits = (
        await table.query()
        .nearest_to_text(fuzzy_mq, columns=["title", "body"])
        .to_list()
    )
    assert sorted(r["id"] for r in fuzzy_hits) == [1, 2]
    assert (
        await table.query()
        .nearest_to_text(MatchQuery("aple", fuzziness=0), columns=["title", "body"])
        .to_list()
        == []
    )
    assert fuzzy_mq.column is None

    # PhraseQuery binds single column and rejects multiple columns
    pq = PhraseQuery("apple pie")
    pq_title = await table.query().nearest_to_text(pq, columns="title").to_list()
    pq_body = await table.query().nearest_to_text(pq, columns="body").to_list()
    assert [r["id"] for r in pq_title] == [1]
    assert [r["id"] for r in pq_body] == [2]
    assert pq.column is None
    with pytest.raises(ValueError, match="multiple columns"):
        table.query().nearest_to_text(pq, columns=["title", "body"])

    # BooleanQuery and BoostQuery bind unbound leaf clauses recursively
    bool_q = BooleanQuery(
        [(Occur.MUST, MatchQuery("apple")), (Occur.MUST_NOT, MatchQuery("split"))]
    )
    bool_hits = await table.query().nearest_to_text(bool_q, columns="title").to_list()
    assert [r["id"] for r in bool_hits] == [1]
    assert bool_q.queries[0][1].column is None

    boost_q = BoostQuery(MatchQuery("apple"), MatchQuery("split"))
    boost_hits = await table.query().nearest_to_text(boost_q, columns="body").to_list()
    assert [r["id"] for r in boost_hits] == [2]
    assert boost_q.positive.column is None

    # AsyncVectorQuery.nearest_to_text (hybrid) applies columns to structured FTS query
    hybrid_title = (
        await table.query()
        .nearest_to([0.0, 0.0])
        .nearest_to_text(MatchQuery("apple"), columns="title")
        .to_list()
    )
    assert hybrid_title[0]["id"] == 1
    hybrid_body = (
        await table.query()
        .nearest_to([0.0, 0.0])
        .nearest_to_text(MatchQuery("apple"), columns="body")
        .to_list()
    )
    assert hybrid_body[0]["id"] == 2

    # Matching explicit columns are accepted; conflicting columns raise ValueError
    same_col = (
        await table.query()
        .nearest_to_text(MatchQuery("apple", column="title"), columns="title")
        .to_list()
    )
    assert [r["id"] for r in same_col] == [1]
    same_multi = (
        await table.query()
        .nearest_to_text(
            MultiMatchQuery("apple", ["title", "body"]), columns=["title", "body"]
        )
        .to_list()
    )
    assert sorted(r["id"] for r in same_multi) == [1, 2]

    for query, bad_cols in [
        (MatchQuery("apple", column="title"), "body"),
        (MatchQuery("apple", column="title"), ["title", "body"]),
        (PhraseQuery("apple pie", column="title"), "body"),
        (MultiMatchQuery("apple", ["title", "body"]), "title"),
        (CombinedFieldsQuery("apple", ["title", "body"]), "title"),
        (BooleanQuery([(Occur.MUST, MatchQuery("apple", column="title"))]), "body"),
    ]:
        with pytest.raises(ValueError, match="Conflicting columns"):
            table.query().nearest_to_text(query, columns=bad_cols)
        with pytest.raises(ValueError, match="Conflicting columns"):
            table.query().nearest_to([0.0, 0.0]).nearest_to_text(
                query, columns=bad_cols
            )


@pytest.mark.parametrize(
    "query",
    [
        MatchQuery("apple", max_expansions=51),
        MatchQuery("apple", fuzziness=1),
        MatchQuery("apple", document_granularity=DocumentGranularity.ROW),
    ],
)
def test_explicit_fts_columns_preserve_match_ranking(tmp_path, query):
    table = ldb.connect(tmp_path).create_table(
        "docs",
        [
            {
                "id": 1,
                "vector": [0.0, 0.0],
                "title": "apple filler filler filler filler",
                "body": "apple filler filler filler filler",
            },
            {
                "id": 2,
                "vector": [0.0, 0.0],
                "title": "apple apple filler filler filler",
                "body": "banana filler filler filler filler",
            },
            {
                "id": 3,
                "vector": [0.0, 0.0],
                "title": "banana filler filler filler filler",
                "body": "apple apple filler filler filler",
            },
            {
                "id": 4,
                "vector": [0.0, 0.0],
                "title": "banana filler filler filler filler",
                "body": "banana filler filler filler filler",
            },
        ],
    )
    for col in ("title", "body"):
        table.create_index(col, config=FTS())

    implicit = table.search(query).select(["id", "_score"]).limit(1).to_list()
    explicit = (
        table.search(query, fts_columns=["title", "body"])
        .select(["id", "_score"])
        .limit(1)
        .to_list()
    )
    assert explicit == implicit
    assert explicit[0]["id"] != 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "query",
    [
        MatchQuery("aple", fuzziness=2),
        BooleanQuery(
            [
                (Occur.MUST, MatchQuery("aple", fuzziness=2)),
                (Occur.MUST_NOT, MatchQuery("missing")),
            ]
        ),
        BoostQuery(MatchQuery("aple", fuzziness=2), MatchQuery("missing")),
    ],
)
async def test_bound_match_query_survives_python_round_trip(tmp_path, query):
    db = await ldb.connect_async(str(tmp_path))
    table = await db.create_table(
        "docs",
        [
            {
                "id": 1,
                "vector": [0.0, 0.0],
                "title": "apple pie",
                "body": "banana split",
            },
            {
                "id": 2,
                "vector": [0.0, 0.0],
                "title": "banana split",
                "body": "apple pie",
            },
        ],
    )
    for column in ("title", "body"):
        await table.create_index(column, config=FTS())

    builder = table.query().nearest_to_text(query, columns=["title", "body"])
    direct = await builder.to_list()
    exported = builder.to_query_object().full_text_query
    assert exported.columns == ["title", "body"]
    replayed = (
        await table.query()
        .nearest_to_text(exported.query, columns=exported.columns)
        .to_list()
    )
    assert {row["id"] for row in direct} == {1, 2}
    assert {row["id"] for row in replayed} == {row["id"] for row in direct}

    # Hybrid query export also preserves structured query options and columns.
    hybrid_builder = (
        table.query()
        .nearest_to([0.0, 0.0])
        .nearest_to_text(query, columns=["title", "body"])
    )
    hybrid_direct = await hybrid_builder.to_list()
    hybrid_exported = hybrid_builder.to_query_object().full_text_query
    assert hybrid_exported.columns == ["title", "body"]
    hybrid_replayed = (
        await table.query()
        .nearest_to([0.0, 0.0])
        .nearest_to_text(hybrid_exported.query, columns=hybrid_exported.columns)
        .to_list()
    )
    assert {row["id"] for row in hybrid_direct} == {1, 2}
    assert {row["id"] for row in hybrid_replayed} == {
        row["id"] for row in hybrid_direct
    }
