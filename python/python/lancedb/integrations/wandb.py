# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""Track versioned LanceDB inputs with Weights & Biases Artifacts."""

from __future__ import annotations

import json
import os
import sys
import warnings
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING

from .table_ref import TableRef, _json

if TYPE_CHECKING:
    from wandb import Artifact
    from wandb.apis.public import Run as PublicRun
    from wandb.sdk.wandb_run import Run

    from ..db import DBConnection
    from ..permutation import Permutation
    from ..streaming import StreamingDataset
    from ..table import Table


_REF_FILENAME = "lancedb-table-ref.json"


def _wandb():
    try:
        import wandb
    except ModuleNotFoundError as exc:
        if exc.name != "wandb":
            raise
        raise ImportError(
            "Install the W&B integration with pip install 'lancedb[wandb]'"
        ) from exc
    return wandb


def _is_primary_rank() -> bool:
    distributed = sys.modules.get("torch.distributed")
    if distributed is not None and distributed.is_initialized():
        return distributed.get_rank() == 0
    rank = os.environ.get("RANK", "").strip()
    if rank and int(rank) != 0:
        return False
    ray_train = sys.modules.get("ray.train")
    if ray_train is not None:
        # Importing Ray does not mean that this process is a Train worker.
        with warnings.catch_warnings():
            warnings.filterwarnings(
                "ignore", message="`get_world_rank` is meant to only be called inside"
            )
            try:
                return ray_train.get_context().get_world_rank() in (None, 0)
            except RuntimeError as exc:
                if str(exc) != "TrainContext has not been initialized.":
                    raise
    return True


def _versioned_name(artifact: Artifact) -> str:
    collection = artifact.name.split(":", 1)[0]
    return f"{artifact.entity}/{artifact.project}/{collection}:{artifact.version}"


def log_input(
    run: Run | None,
    source: Table | Permutation | StreamingDataset,
    *,
    pin: bool | str = False,
) -> TableRef:
    """Record a LanceDB input as a dataset Artifact used by an online W&B run.

    The artifact contains ``lancedb-table-ref.json``. The run config's
    ``lancedb`` entry points to the exact artifact version for the most
    recently logged input. A nonzero distributed rank returns an unpinned
    TableRef without accessing W&B and may pass ``run=None``.

    Examples
    --------
    ```python
    import wandb
    from lancedb.integrations.wandb import log_input

    with wandb.init(project="training") as run:
        log_input(run, db.open_table("examples"), pin=True)
    ```
    """
    if not _is_primary_rank():
        return TableRef.from_source(source)
    if run is None or run.offline or run.disabled:
        raise ValueError("log_input requires an online W&B run to record artifact use")

    wandb = _wandb()
    ref = TableRef.from_source(source, pin=pin)
    artifact = wandb.Artifact(f"lancedb-{ref.digest}", type="dataset")
    with artifact.new_file(_REF_FILENAME, encoding="utf-8") as file:
        file.write(_json(ref.to_dict()))

    used = run.use_artifact(artifact)
    spec = ref.spec
    run.config.update(
        {
            "lancedb": {
                "table": spec["name"],
                "branch": spec["branch"],
                "version": spec["version"],
                "num_rows": ref.provenance["num_rows"],
                "digest": ref.digest,
                "artifact": _versioned_name(used),
            }
        },
        allow_val_change=True,
    )
    return ref


def _input_artifact(run_or_artifact: Run | PublicRun | Artifact) -> Artifact:
    wandb = _wandb()
    from wandb.sdk.wandb_run import Run

    if isinstance(run_or_artifact, wandb.Artifact):
        return run_or_artifact
    summary = run_or_artifact.config.get("lancedb")
    name = summary.get("artifact") if isinstance(summary, dict) else None
    if not isinstance(name, str) or not name:
        raise ValueError("The W&B run does not record a LanceDB input artifact")
    if isinstance(run_or_artifact, Run):
        api = wandb.Api(overrides={"base_url": run_or_artifact.settings.base_url})
        return api.artifact(name, type="dataset")
    for artifact in run_or_artifact.used_artifacts():
        if _versioned_name(artifact) == name:
            return artifact
    raise ValueError(
        "The recorded LanceDB input is absent from the W&B run's used artifacts"
    )


def open_input(
    run_or_artifact: Run | PublicRun | Artifact,
    *,
    db: DBConnection,
    permutation_db: DBConnection | None = None,
) -> Table | Permutation | StreamingDataset:
    """Open a Table, Permutation, or StreamingDataset recorded in W&B.

    Pass an active run, a public run returned by ``wandb.Api().run(...)``, or
    the dataset Artifact itself. Supply authenticated LanceDB connections for
    the base table and, if stored separately, the persisted permutation plan.
    """
    artifact = _input_artifact(run_or_artifact)
    if artifact.type != "dataset":
        raise ValueError("A LanceDB input must be stored in a W&B dataset artifact")
    if artifact.is_draft():
        # get_entry() is only available on committed artifacts.
        entry = artifact.manifest.entries[_REF_FILENAME]
        if entry.local_path is None:
            raise ValueError("The draft W&B artifact has no local LanceDB ref file")
        payload = Path(entry.local_path).read_text(encoding="utf-8")
    else:
        with TemporaryDirectory() as directory:
            path = Path(artifact.get_entry(_REF_FILENAME).download(root=directory))
            payload = path.read_text(encoding="utf-8")
    ref = TableRef.from_dict(json.loads(payload))
    if ref.spec["kind"] == "permutation":
        return ref.open_permutation(db=db, permutation_db=permutation_db)
    if ref.spec["kind"] == "streaming":
        return ref._open_streaming(db=db, permutation_db=permutation_db)
    return ref.open_table(db=db)
