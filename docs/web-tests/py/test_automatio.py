# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors


def store_parts() -> None:
    # --8<-- [start:automatio_store]
    import lancedb
    from lancedb.index import FTS

    parts = [
        {
            "url": "https://example.com/cats",
            "title": "Cats / Sleep",
            "text": "Cats sleep for most of the day.",
        },
        {
            "url": "https://example.com/rivers",
            "title": "Rivers / Length",
            "text": "The Nile and the Amazon are the two longest rivers.",
        },
    ]

    db = lancedb.connect("library.lancedb")
    table = db.create_table("pages", data=parts, mode="overwrite")
    table.create_index("text", config=FTS())
    # --8<-- [end:automatio_store]


def search_parts() -> list[dict]:
    # --8<-- [start:automatio_search]
    import lancedb

    db = lancedb.connect("library.lancedb")
    table = db.open_table("pages")

    results = table.search("longest rivers", query_type="fts").limit(2).to_list()
    for row in results:
        print(row["url"], row["title"], row["text"])
    # --8<-- [end:automatio_search]
    return results


def test_automatio_page_library(tmp_path, monkeypatch) -> None:
    monkeypatch.chdir(tmp_path)

    store_parts()
    # Search through a new connection, as the agent does after a restart.
    results = search_parts()

    assert [row["url"] for row in results] == ["https://example.com/rivers"]
