# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import pytest


def search_markdown_chunks() -> list[dict]:
    # --8<-- [start:cocoindex_search]
    import lancedb
    from sentence_transformers import SentenceTransformer

    model = SentenceTransformer("sentence-transformers/all-MiniLM-L6-v2")
    db = lancedb.connect("./lancedb_data")
    table = db.open_table("doc_embeddings")

    query = "Which animal sleeps a lot?"
    results = (
        table.search(model.encode(query), vector_column_name="embedding")
        .select(["filename", "text"])
        .limit(3)
        .to_list()
    )
    for row in results:
        print(f"{row['_distance']:.3f}", row["filename"])
    # --8<-- [end:cocoindex_search]
    return results


def test_cocoindex_markdown_to_lancedb(tmp_path, monkeypatch) -> None:
    pytest.importorskip("cocoindex")
    pytest.importorskip("sentence_transformers")

    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("COCOINDEX_DB", str(tmp_path / "cocoindex.db"))
    sources = tmp_path / "markdown_files"
    sources.mkdir()
    (sources / "cats.md").write_text(
        "# Cats\n\nCats are small carnivores that sleep for most of the day.\n"
    )
    (sources / "rivers.md").write_text(
        "# Rivers\n\nThe Nile and the Amazon are the two longest rivers.\n"
    )

    # --8<-- [start:cocoindex_app]
    import pathlib
    from collections.abc import AsyncIterator
    from dataclasses import dataclass
    from typing import Annotated

    import cocoindex as coco
    from cocoindex.connectors import lancedb, localfs
    from cocoindex.ops.sentence_transformers import SentenceTransformerEmbedder
    from cocoindex.ops.text import RecursiveSplitter
    from cocoindex.resources.chunk import Chunk
    from cocoindex.resources.file import FileLike, PatternFilePathMatcher
    from cocoindex.resources.id import IdGenerator
    from numpy.typing import NDArray

    LANCEDB_URI = "./lancedb_data"
    TABLE_NAME = "doc_embeddings"

    LANCE_DB = coco.ContextKey[lancedb.LanceAsyncConnection]("text_embedding_db")
    EMBEDDER = coco.ContextKey[SentenceTransformerEmbedder](
        "embedder", detect_change=True
    )

    _splitter = RecursiveSplitter()

    @dataclass
    class DocEmbedding:
        id: int
        filename: str
        chunk_start: int
        chunk_end: int
        text: str
        embedding: Annotated[NDArray, EMBEDDER]

    @coco.lifespan
    async def coco_lifespan(builder: coco.EnvironmentBuilder) -> AsyncIterator[None]:
        conn = await lancedb.connect_async(LANCEDB_URI)
        builder.provide(LANCE_DB, conn)
        builder.provide(
            EMBEDDER,
            SentenceTransformerEmbedder("sentence-transformers/all-MiniLM-L6-v2"),
        )
        yield

    @coco.fn
    async def process_chunk(
        chunk: Chunk,
        filename: pathlib.PurePath,
        id_gen: IdGenerator,
        table: lancedb.TableTarget[DocEmbedding],
    ) -> None:
        table.declare_row(
            row=DocEmbedding(
                id=await id_gen.next_id(chunk.text),
                filename=str(filename),
                chunk_start=chunk.start.char_offset,
                chunk_end=chunk.end.char_offset,
                text=chunk.text,
                embedding=await coco.use_context(EMBEDDER).embed(chunk.text),
            ),
        )

    @coco.fn(memo=True)
    async def process_file(
        file: FileLike,
        table: lancedb.TableTarget[DocEmbedding],
    ) -> None:
        text = await file.read_text()
        chunks = _splitter.split(
            text, chunk_size=2000, chunk_overlap=500, language="markdown"
        )
        id_gen = IdGenerator()
        await coco.map(process_chunk, chunks, file.file_path.path, id_gen, table)

    @coco.fn
    async def app_main(sourcedir: pathlib.Path) -> None:
        table = await lancedb.mount_table_target(
            LANCE_DB,
            table_name=TABLE_NAME,
            table_schema=await lancedb.TableSchema.from_class(
                DocEmbedding, primary_key=["id"]
            ),
        )
        files = localfs.walk_dir(
            sourcedir,
            recursive=True,
            path_matcher=PatternFilePathMatcher(included_patterns=["**/*.md"]),
        )
        await coco.mount_each(process_file, files.items(), table)

    app = coco.App(
        coco.AppConfig(name="TextEmbeddingLanceDB"),
        app_main,
        sourcedir=pathlib.Path("./markdown_files"),
    )
    # --8<-- [end:cocoindex_app]

    import lancedb as lancedb_sdk

    def rows_by_file() -> dict[str, list[str]]:
        table = lancedb_sdk.connect("./lancedb_data").open_table(TABLE_NAME)
        grouped: dict[str, list[str]] = {}
        for row in table.to_arrow().to_pylist():
            grouped.setdefault(pathlib.Path(row["filename"]).name, []).append(
                row["text"]
            )
        return grouped

    app.update_blocking()
    assert sorted(rows_by_file()) == ["cats.md", "rivers.md"]

    results = search_markdown_chunks()
    assert pathlib.Path(results[0]["filename"]).name == "cats.md"

    # A later run applies only the changes: an edited file replaces its rows,
    # and a deleted file's rows are removed.
    (sources / "cats.md").write_text("# Cats\n\nCats spend much of the day asleep.\n")
    (sources / "rivers.md").unlink()
    app.update_blocking()
    assert rows_by_file() == {
        "cats.md": ["# Cats\n\nCats spend much of the day asleep."]
    }
