# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import os

import pytest


def require_env(var_name: str) -> str:
    """Skip the test unless the required environment variable is provided."""
    value = os.environ.get(var_name)
    if not value:
        pytest.skip(f"Set {var_name} to run this integration snippet")
    return value


def test_tinyfish_search_and_fetch() -> None:
    require_env("TINYFISH_API_KEY")
    pytest.importorskip("tinyfish")
    pytest.importorskip("sentence_transformers")

    # --8<-- [start:tinyfish_search]
    import os

    from tinyfish import TinyFish

    client = TinyFish(api_key=os.environ["TINYFISH_API_KEY"])

    search = client.search.query(
        "LanceDB full-text search and SQL filters",
        include_domains="docs.lancedb.com",
    )
    urls = [result.url for result in search.results[:5]]
    for result in search.results[:5]:
        print(result.position, result.title, result.url)
    # --8<-- [end:tinyfish_search]

    assert urls

    # --8<-- [start:tinyfish_fetch]
    pages = []
    if urls:
        fetched = client.fetch.get_contents(urls=urls, format="markdown")
        pages = [page for page in fetched.results if page.text]
        for error in fetched.errors:
            print("Skipped", error.url, error.error)
    print(f"Fetched {len(pages)} pages")
    # --8<-- [end:tinyfish_fetch]

    assert pages

    # --8<-- [start:tinyfish_chunk]
    def chunk_markdown(markdown: str, max_chars: int = 1000) -> list[str]:
        chunks, current = [], ""
        for paragraph in markdown.split("\n\n"):
            if current and len(current) + len(paragraph) > max_chars:
                chunks.append(current.strip())
                current = ""
            current += paragraph + "\n\n"
        if current.strip():
            chunks.append(current.strip())
        return chunks

    # --8<-- [end:tinyfish_chunk]

    # --8<-- [start:tinyfish_table]
    import tempfile

    import lancedb
    from lancedb.embeddings import get_registry
    from lancedb.pydantic import LanceModel, Vector

    embedder = (
        get_registry().get("sentence-transformers").create(name="all-MiniLM-L6-v2")
    )

    class WebChunk(LanceModel):
        text: str = embedder.SourceField()
        vector: Vector(embedder.ndims()) = embedder.VectorField()
        source_url: str
        title: str

    rows = [
        {
            "text": chunk,
            "source_url": page.final_url or page.url,
            "title": page.title or "",
        }
        for page in pages
        for chunk in chunk_markdown(page.text)
    ]

    db = lancedb.connect(tempfile.mkdtemp(prefix="lancedb-tinyfish-"))
    table = db.create_table("tinyfish_pages", schema=WebChunk)
    if rows:
        table.add(rows)
    print(f"Added {table.count_rows()} chunks")
    # --8<-- [end:tinyfish_table]

    assert table.count_rows() == len(rows) > 0

    # --8<-- [start:tinyfish_query]
    results = (
        table.search("How do I filter rows with SQL while searching?")
        .select(["title", "source_url", "text", "_distance"])
        .limit(3)
        .to_list()
    )
    for row in results:
        print(f"{row['_distance']:.3f}", row["source_url"])
    # --8<-- [end:tinyfish_query]

    assert results
    assert all(row["source_url"].startswith("https://") for row in results)

    # --8<-- [start:tinyfish_add_news]
    news = client.search.query("LanceDB release", domain_type="news")
    news_urls = [result.url for result in news.results[:5]]
    if news_urls:
        fetched_news = client.fetch.get_contents(urls=news_urls, format="markdown")
        for error in fetched_news.errors:
            print("Skipped", error.url, error.error)
        news_rows = [
            {
                "text": chunk,
                "source_url": page.final_url or page.url,
                "title": page.title or "",
            }
            for page in fetched_news.results
            if page.text
            for chunk in chunk_markdown(page.text)
        ]
        if news_rows:
            table.add(news_rows)
    print(f"Table now holds {table.count_rows()} chunks")
    # --8<-- [end:tinyfish_add_news]

    assert table.count_rows() >= len(rows)


def test_tinyfish_examples_on_canned_responses(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Run the examples on canned responses, including a page that could not be fetched."""
    tinyfish = pytest.importorskip("tinyfish")
    pytest.importorskip("sentence_transformers")
    from tinyfish.fetch.types import FetchError, FetchResponse, FetchResult
    from tinyfish.search.types import SearchQueryResponse, SearchResult

    pages = {
        f"https://docs.lancedb.com/{slug}": f"# {slug.title()}\n\nLanceDB {slug} guide."
        for slug in ("search", "sql", "indexing")
    }
    asked = []

    class FakeSearch:
        def query(self, query: str, **kwargs) -> SearchQueryResponse:
            asked.append(kwargs)
            urls = [*pages, "https://docs.lancedb.com/missing"]
            if kwargs.get("domain_type") == "news":
                urls = ["https://example.com/lancedb-release"]
            return SearchQueryResponse(
                query=query,
                results=[
                    SearchResult(
                        position=i + 1,
                        site_name="docs.lancedb.com",
                        snippet="",
                        title=url.rsplit("/", 1)[-1].title(),
                        url=url,
                    )
                    for i, url in enumerate(urls)
                ],
                total_results=len(urls),
            )

    class FakeFetch:
        def get_contents(self, urls: list[str], **kwargs) -> FetchResponse:
            assert kwargs == {"format": "markdown"}
            known = {
                **pages,
                "https://example.com/lancedb-release": "# Release\n\nNew.",
            }
            return FetchResponse(
                results=[
                    FetchResult(
                        url=url,
                        title=url.rsplit("/", 1)[-1],
                        text=known[url],
                        format="markdown",
                    )
                    for url in urls
                    if url in known
                ],
                errors=[
                    FetchError(url=url, error="page_not_found")
                    for url in urls
                    if url not in known
                ],
            )

    class FakeTinyFish:
        def __init__(self, api_key: str) -> None:
            self.search = FakeSearch()
            self.fetch = FakeFetch()

    import lancedb

    connections = []
    connect = lancedb.connect

    def recording_connect(*args, **kwargs):
        connections.append(connect(*args, **kwargs))
        return connections[-1]

    monkeypatch.setenv("TINYFISH_API_KEY", "tf-test")
    monkeypatch.setattr(tinyfish, "TinyFish", FakeTinyFish)
    monkeypatch.setattr(lancedb, "connect", recording_connect)

    test_tinyfish_search_and_fetch()

    assert asked == [{"include_domains": "docs.lancedb.com"}, {"domain_type": "news"}]
    assert (
        "Skipped https://docs.lancedb.com/missing page_not_found"
        in capsys.readouterr().out
    )
    source_urls = (
        connections[0].open_table("tinyfish_pages").to_pandas()["source_url"].tolist()
    )
    assert sorted(set(source_urls)) == sorted(
        [*pages, "https://example.com/lancedb-release"]
    )
