# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors


def test_auto_cleanup_creation(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)

    # --8<-- [start:embedded_auto_cleanup]
    import lancedb

    db = lancedb.connect("./sample-lancedb")
    table = db.create_table(
        "items",
        data=[{"id": 1}],
        storage_options={
            "auto_cleanup_interval": "20",
            "auto_cleanup_older_than_secs": "2592000",  # 30 days
        },
    )
    # --8<-- [end:embedded_auto_cleanup]

    import lance

    assert table.count_rows() == 1
    config = lance.dataset(tmp_path / "sample-lancedb" / "items.lance").config()
    assert config["lance.auto_cleanup.interval"] == "20"
    assert config["lance.auto_cleanup.older_than"] == "30days"
