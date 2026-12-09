# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import json
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import lancedb
import pyarrow as pa
import pytest
from lancedb.integrations import TableRef
from lancedb.integrations.wandb import log_input, open_input
from lancedb.permutation import permutation_builder


_REF_FILE = "lancedb-table-ref.json"


@pytest.fixture
def wandb(tmp_path, monkeypatch):
    for setting in ("CACHE", "CONFIG", "DATA"):
        monkeypatch.setenv(f"WANDB_{setting}_DIR", str(tmp_path / setting.lower()))
    monkeypatch.delenv("RANK", raising=False)
    return pytest.importorskip("wandb")


def test_log_input_records_a_dataset_use_and_reads_the_artifact(wandb, tmp_db):
    class Run:
        offline = False
        disabled = False
        config = wandb.Config()

        def use_artifact(self, artifact):
            # Stop at the network boundary. W&B stages the real artifact file.
            self.artifact = artifact
            return SimpleNamespace(
                name=f"{artifact.name}:latest",
                version="v2",
                entity="team",
                project="training",
            )

    table = tmp_db.create_table("samples", [{"id": 4}])
    run = Run()
    ref = log_input(run, table, pin=True)
    assert run.artifact.type == "dataset"
    assert run.artifact.name == f"lancedb-{ref.digest}"
    assert set(run.artifact.manifest.entries) == {_REF_FILE}
    entry = run.artifact.manifest.entries[_REF_FILE]
    contents = Path(entry.local_path).read_bytes()
    assert json.loads(contents) == ref.to_dict()
    assert run.config["lancedb"] == {
        "table": "samples",
        "branch": "main",
        "version": 1,
        "num_rows": 1,
        "digest": ref.digest,
        "artifact": f"team/training/lancedb-{ref.digest}:v2",
    }
    assert log_input(run, table, pin=True) == ref
    entry = run.artifact.manifest.entries[_REF_FILE]
    assert Path(entry.local_path).read_bytes() == contents

    table.add([{"id": 5}])
    assert open_input(run.artifact, db=tmp_db).to_arrow().to_pylist() == [{"id": 4}]
    tmp_db.drop_table("samples")
    tmp_db.create_table("samples", [{"id": 99}])
    with pytest.raises(ValueError, match="snapshot identity mismatch for 'samples'"):
        open_input(run.artifact, db=tmp_db)


def test_open_input_downloads_the_recorded_artifact_version(
    wandb, tmp_db, tmp_path, monkeypatch
):
    from wandb.apis.public import Run as PublicRun

    table = tmp_db.create_table("samples", [{"id": 1}])

    def committed_artifact(ref, version):
        artifact = Mock(spec=wandb.Artifact)
        artifact.type = "dataset"
        artifact.name = "training-input:latest"
        artifact.entity = "team"
        artifact.project = "training"
        artifact.version = version
        artifact.is_draft.return_value = False

        def download(root):
            path = Path(root) / _REF_FILE
            path.write_text(json.dumps(ref.to_dict()), encoding="utf-8")
            return str(path)

        artifact.get_entry.return_value.download.side_effect = download
        return artifact

    recorded = committed_artifact(TableRef.from_source(table), "v0")
    table.add([{"id": 2}])
    newer = committed_artifact(TableRef.from_source(table), "v1")
    name = "team/training/training-input:v0"
    config = {"lancedb": {"artifact": name}}
    public_run = Mock(spec=PublicRun)
    public_run.config = config
    public_run.used_artifacts.return_value = iter((newer, recorded))

    expected = [{"id": 1}]
    assert open_input(recorded, db=tmp_db).to_arrow().to_pylist() == expected
    assert open_input(public_run, db=tmp_db).to_arrow().to_pylist() == expected
    public_run.used_artifacts.assert_called_once_with()

    with wandb.init(
        project="training", mode="offline", dir=tmp_path, config=config
    ) as run:
        api = Mock(spec=wandb.Api)
        api.artifact.return_value = recorded
        create_api = Mock(return_value=api)
        monkeypatch.setattr(wandb, "Api", create_api)
        assert open_input(run, db=tmp_db).to_arrow().to_pylist() == expected
        create_api.assert_called_once_with(
            overrides={"base_url": run.settings.base_url}
        )
        api.artifact.assert_called_once_with(name, type="dataset")

    assert recorded.get_entry.call_count == 3
    recorded.get_entry.assert_called_with(_REF_FILE)
    newer.get_entry.assert_not_called()


def test_wandb_offline_run_has_no_use_artifact_api(wandb, tmp_db, tmp_path):
    table = tmp_db.create_table("samples", [{"id": 1}])
    with wandb.init(project="training", mode="offline", dir=tmp_path) as run:
        assert run.offline
        artifact = wandb.Artifact("input", type="dataset")
        with pytest.raises(TypeError, match="Cannot use artifact when in offline mode"):
            run.use_artifact(artifact)
        with pytest.raises(ValueError, match="requires an online W&B run"):
            log_input(run, table, pin=True)
        assert "lancedb" not in run.config
        assert table.tags.list() == {}


@pytest.mark.parametrize("launcher", ["torchrun", "torch-distributed", "ray-train"])
def test_log_input_ignores_nonzero_rank_side_effects(
    wandb, tmp_db, monkeypatch, launcher
):
    if launcher == "torchrun":
        monkeypatch.setenv("RANK", "1")
    elif launcher == "torch-distributed":
        monkeypatch.setitem(
            sys.modules,
            "torch.distributed",
            SimpleNamespace(is_initialized=lambda: True, get_rank=lambda: 1),
        )
    else:
        monkeypatch.setitem(
            sys.modules,
            "ray.train",
            SimpleNamespace(
                get_context=lambda: SimpleNamespace(get_world_rank=lambda: 1)
            ),
        )

    table = tmp_db.create_table("samples", [{"id": 4}])
    ref = log_input(None, table, pin=True)
    assert ref.digest == TableRef.from_source(table).digest
    assert ref.retention == {}
    assert table.tags.list() == {}


@pytest.mark.parametrize("plan_mode", ["random", "block", "persisted", "custom"])
def test_streaming_ref_reopens_in_another_process(wandb, tmp_path, plan_mode):
    pytest.importorskip("torch")
    from lancedb.streaming import StreamingDataset

    db = lancedb.connect(tmp_path / "source")
    plans = lancedb.connect(tmp_path / "plans")
    table = db.create_table("training", pa.table({"id": range(32)}))
    if plan_mode == "persisted":
        plan = (
            permutation_builder(table)
            .filter("id >= 8")
            .split_sequential(fixed=4)
            .persist(plans, "plan")
            .execute()
        )
        options = {"permutation_table": plan}
    elif plan_mode == "custom":

        def persist_plan(builder):
            return builder.split_sequential(fixed=4).persist(plans, "plan")

        options = {"filter": "id >= 8", "split_strategy": persist_plan}
    else:
        options = {"filter": "id >= 8", "shuffle_seed": 199, "epoch": 2}
        if plan_mode == "block":
            options["block_size"] = 4
    distributed = {"num_splits": 4, "rank": 1, "world_size": 2}
    source = StreamingDataset(
        table, columns={"offset_id": "id + 10"}, **distributed, **options
    )
    ref = TableRef.from_source(source)
    expected = list(source)
    assert len(expected) == ref.provenance["num_rows"] == 12
    assert all(
        row.keys() == {"offset_id"} and row["offset_id"] >= 18 for row in expected
    )
    assert ref.spec["streaming"]["rank"] == 1
    if plan_mode == "random":
        options["shuffle_seed"] = 200
        other = StreamingDataset(
            table, columns={"offset_id": "id + 10"}, **distributed, **options
        )
        assert TableRef.from_source(other).digest != ref.digest
        assert list(other) != expected
    table.delete("id >= 8")
    if plan_mode in ("persisted", "custom"):
        plans.open_table("plan").delete("true")
    path = tmp_path / _REF_FILE
    path.write_text(json.dumps(ref.to_dict()), encoding="utf-8")

    result = subprocess.run(
        [
            sys.executable,
            "-c",
            """
import json
import sys
import lancedb
import wandb
from lancedb.integrations.wandb import open_input

artifact = wandb.Artifact('saved-input', type='dataset')
artifact.add_file(sys.argv[1], name='lancedb-table-ref.json')
dataset = open_input(artifact, db=lancedb.connect(sys.argv[2]),
                     permutation_db=lancedb.connect(sys.argv[3]))
print(json.dumps(list(dataset)))
""",
            str(path),
            db.uri,
            plans.uri,
        ],
        check=True,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert json.loads(result.stdout) == expected
