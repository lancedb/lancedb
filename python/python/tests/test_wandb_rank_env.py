# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import io
import json
import sys
from contextlib import contextmanager
from types import SimpleNamespace

import pytest
from lancedb.integrations import TableRef
from lancedb.integrations.wandb import _is_primary_rank, log_input


@pytest.fixture
def clean_rank_env(monkeypatch):
    monkeypatch.delenv("RANK", raising=False)
    monkeypatch.delitem(sys.modules, "torch.distributed", raising=False)
    monkeypatch.delitem(sys.modules, "ray.train", raising=False)


class _FakeConfig:
    def __init__(self):
        self._data = {}

    def __contains__(self, key):
        return key in self._data

    def __getitem__(self, key):
        return self._data[key]

    def update(self, mapping, allow_val_change=False):  # noqa: ARG002
        self._data.update(mapping)


class _FakeArtifact:
    def __init__(self, name, type):
        self.name = name
        self.type = type
        self.files = {}

    @contextmanager
    def new_file(self, filename, encoding="utf-8"):  # noqa: ARG002
        buf = io.StringIO()
        yield buf
        self.files[filename] = buf.getvalue()


def _make_fake_run():
    class _FakeRun:
        offline = False
        disabled = False

        def __init__(self):
            self.config = _FakeConfig()
            self.used_artifacts = []

        def use_artifact(self, artifact):
            self.used_artifacts.append(artifact)
            return SimpleNamespace(
                name=f"{artifact.name}:latest",
                version="v0",
                entity="team",
                project="training",
            )

    return _FakeRun()


@pytest.mark.parametrize("raw_rank", [None, "", "   ", "\t\n ", "0", " 0 "])
def test_is_primary_rank_empty_and_whitespace_treated_as_zero(
    clean_rank_env, monkeypatch, raw_rank
):
    if raw_rank is not None:
        monkeypatch.setenv("RANK", raw_rank)
    assert _is_primary_rank() is True


@pytest.mark.parametrize("raw_rank", ["1", " 2 "])
def test_is_primary_rank_nonzero_returns_false(clean_rank_env, monkeypatch, raw_rank):
    monkeypatch.setenv("RANK", raw_rank)
    assert _is_primary_rank() is False


@pytest.mark.parametrize("raw_rank", ["abc", "1.5"])
def test_is_primary_rank_invalid_raises_value_error(
    clean_rank_env, monkeypatch, raw_rank
):
    monkeypatch.setenv("RANK", raw_rank)
    with pytest.raises(ValueError):
        _is_primary_rank()


@pytest.mark.parametrize("raw_rank", ["", "   ", "0"])
def test_log_input_run_none_with_primary_rank_env(
    clean_rank_env, tmp_db, monkeypatch, raw_rank
):
    table = tmp_db.create_table("samples", [{"id": 1}])
    monkeypatch.setenv("RANK", raw_rank)
    with pytest.raises(ValueError, match="requires an online W&B run"):
        log_input(None, table)


def test_log_input_run_none_with_nonzero_rank_env(clean_rank_env, tmp_db, monkeypatch):
    table = tmp_db.create_table("samples", [{"id": 1}])
    monkeypatch.setenv("RANK", "1")
    ref = log_input(None, table, pin=True)
    assert ref.digest == TableRef.from_source(table).digest
    assert ref.retention == {}
    assert table.tags.list() == {}


def test_log_input_run_none_with_invalid_rank_env(clean_rank_env, tmp_db, monkeypatch):
    table = tmp_db.create_table("samples", [{"id": 1}])
    monkeypatch.setenv("RANK", "abc")
    with pytest.raises(ValueError, match="invalid literal for int"):
        log_input(None, table)


@pytest.mark.parametrize("raw_rank", ["", "   "])
def test_log_input_mocked_run_with_blank_rank_env(
    clean_rank_env, tmp_db, monkeypatch, raw_rank
):
    import lancedb.integrations.wandb as wandb_integration

    table = tmp_db.create_table("samples", [{"id": 4}])
    monkeypatch.setenv("RANK", raw_rank)
    monkeypatch.setattr(
        wandb_integration,
        "_wandb",
        lambda: SimpleNamespace(Artifact=_FakeArtifact),
    )
    run = _make_fake_run()

    ref = log_input(run, table, pin=True)
    assert ref.retention != {}
    assert len(run.used_artifacts) == 1
    artifact = run.used_artifacts[0]
    assert artifact.type == "dataset"
    assert json.loads(artifact.files["lancedb-table-ref.json"]) == ref.to_dict()
    assert run.config["lancedb"]["digest"] == ref.digest
    assert run.config["lancedb"]["artifact"] == (
        f"team/training/lancedb-{ref.digest}:v0"
    )


def test_log_input_mocked_run_with_nonzero_rank_skips_wandb(
    clean_rank_env, tmp_db, monkeypatch
):
    import lancedb.integrations.wandb as wandb_integration

    table = tmp_db.create_table("samples", [{"id": 4}])
    monkeypatch.setenv("RANK", "1")
    monkeypatch.setattr(
        wandb_integration,
        "_wandb",
        lambda: pytest.fail("_wandb should not be called on nonzero rank"),
    )
    run = _make_fake_run()

    ref = log_input(run, table, pin=True)
    assert ref.retention == {}
    assert table.tags.list() == {}
    assert run.used_artifacts == []
    assert "lancedb" not in run.config
