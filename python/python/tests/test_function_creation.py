# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import hashlib
import json
from pathlib import Path

import pyarrow as pa
import pytest

import lancedb
from lancedb.functions import (
    BlobWriter,
    FunctionDefinition,
    FunctionRegistrationRequest,
    FunctionVersion,
    function,
)


def _stored_function_version():
    fixture = (
        Path(__file__).parents[3]
        / "rust/lancedb/tests/fixtures/first_class_functions/v1"
        / "remote_function_version.canonical.json"
    )
    return json.loads(fixture.read_text())


@pytest.mark.asyncio
async def test_checkout_git_commit_round_trips_outside_version_inputs(
    tmp_path, monkeypatch
):
    flight = pytest.importorskip("pyarrow.flight")
    stored = _stored_function_version()
    project = lancedb.CheckoutProject(tmp_path, "c" * 40, "")
    requests = []

    @function(name=stored["name"])
    def scale(value: float) -> float:
        return value * 2

    @function(name=stored["name"])
    def revised(value: float) -> float:
        return value * 3

    versions = {}
    request = scale.registration_request

    def prepare(self, module, export):
        return request, ("project text", "lock text")

    monkeypatch.setattr(lancedb.CheckoutProject, "_prepare", prepare)

    class FunctionServer(flight.FlightServerBase):
        def do_get(self, context, ticket):
            if b"CREATE FUNCTION" in ticket.ticket:
                _, marker, body = ticket.ticket.partition(b" FROM '{")
                assert marker
                request, _ = json.JSONDecoder().raw_decode("{" + body.decode())
                requests.append(request)
                inputs = {k: v for k, v in request.items() if k != "git_commit"}
                stored["version"] = versions.setdefault(
                    json.dumps(inputs, sort_keys=True), str(len(versions) + 1)
                )
                if "git_commit" in request:
                    stored["git_commit"] = request["git_commit"]
                else:
                    stored.pop("git_commit", None)
                result = pa.table({"definition": [json.dumps(stored)]})
            else:
                assert b"DESCRIBE FUNCTION" in ticket.ticket
                result = pa.table({"description": [json.dumps(stored)]})
                result = result.replace_schema_metadata(
                    {b"lancedb.describe.format": b"json"}
                )
            return flight.RecordBatchStream(result)

    with FunctionServer("grpc://127.0.0.1:0") as server:
        options = {
            "api_key": "test-key",
            "host_override": "http://127.0.0.1:1",
            "sql_host_override": f"grpc://127.0.0.1:{server.port}",
        }
        db = lancedb.connect("db://analytics", **options)
        async_db = await lancedb.connect_async("db://analytics", **options)
        args = (project, "demo", "scale")
        first = db.create_function_from_checkout(*args, git_commit="A" * 40)
        assert first.git_commit == "a" * 40
        second = await async_db.create_function_from_checkout(
            *args, git_commit="B" * 64
        )
        assert second.git_commit == "b" * 64
        assert second.version == first.version
        assert db.get_function(first.name, version=first.version).git_commit == "b" * 64
        job = await async_db.create_function_from_checkout_async(*args)
        unknown = await job.wait()
        assert unknown.git_commit is None
        assert unknown.version == first.version
        assert db.get_function(first.name).git_commit is None

        request = revised.registration_request
        changed = db.create_function_from_checkout(*args)
        assert changed.version != first.version
        for invalid in ("a" * 39, "g" * 40, "１" * 40):
            with pytest.raises(ValueError, match="git_commit"):
                db.create_function_from_checkout(*args, git_commit=invalid)

    original, updated, omitted, changed_request = requests
    assert changed_request["artifact"]["digest"] != omitted["artifact"]["digest"]
    assert "git_commit" not in omitted
    assert original == {**omitted, "git_commit": "a" * 40}
    assert updated == {**omitted, "git_commit": "b" * 64}


class Scale:
    def __init__(self, factor: float, offset: int = 0):
        self.factor = factor
        self.offset = offset

    def __call__(self, value: float) -> float:
        return self.factor * value + self.offset


def test_fixed_initialization_round_trips_through_flight_sql():
    flight = pytest.importorskip("pyarrow.flight")
    stored = _stored_function_version()
    definition = function(Scale, name=stored["name"], init={"factor": 0.5})

    class FunctionServer(flight.FlightServerBase):
        def do_get(self, context, ticket):
            if b"CREATE FUNCTION" in ticket.ticket:
                _, marker, body = ticket.ticket.partition(b" FROM '{")
                assert marker
                request, _ = json.JSONDecoder().raw_decode("{" + body.decode())
                stored["signature"] = request["signature"]
                result = pa.table({"definition": [json.dumps(stored)]})
            else:
                assert b"DESCRIBE FUNCTION" in ticket.ticket
                result = pa.table({"description": [json.dumps(stored)]})
                result = result.replace_schema_metadata(
                    {b"lancedb.describe.format": b"json"}
                )
            return flight.RecordBatchStream(result)

    with FunctionServer("grpc://127.0.0.1:0") as server:
        db = lancedb.connect(
            "db://analytics",
            api_key="test-key",
            host_override="http://127.0.0.1:1",
            sql_host_override=f"grpc://127.0.0.1:{server.port}",
        )
        created = db.create_function(definition)
        fetched = db.get_function(stored["name"], version=created.version)

    assert (
        created.signature
        == fetched.signature
        == definition.registration_request.signature
    )
    assert fetched(value=lancedb.col("x"), offset=3).initialization == {"offset": 3}


@pytest.mark.asyncio
@pytest.mark.parametrize("entry", ["sync", "sync_job", "async_job"])
@pytest.mark.parametrize("exist_ok", [None, False, True])
async def test_function_exist_ok_forwards_sql_and_keeps_stored_version(entry, exist_ok):
    flight = pytest.importorskip("pyarrow.flight")
    stored = _stored_function_version()
    result = pa.table({"definition": [json.dumps(stored)]})

    @function(name=stored["name"])
    def replacement(value: float) -> float:
        return value * 2

    class FunctionServer(flight.FlightServerBase):
        def __init__(self):
            super().__init__("grpc://127.0.0.1:0")
            self.requests = []

        def do_get(self, context, ticket):
            self.requests.append(ticket.ticket)
            return flight.RecordBatchStream(result)

    with FunctionServer() as server:
        options = {
            "api_key": "test-key",
            "host_override": "http://localhost:10024",
            "sql_host_override": f"grpc://127.0.0.1:{server.port}",
        }
        kwargs = {} if exist_ok is None else {"exist_ok": exist_ok}
        kwargs["namespace_path"] = ["team"]
        if entry == "async_job":
            db = await lancedb.connect_async("db://analytics", **options)
            job = await db.create_function_async(replacement, **kwargs)
            version = await job.wait()
        else:
            db = lancedb.connect("db://analytics", **options)
            if entry == "sync_job":
                version = db.create_function_async(replacement, **kwargs).wait()
            else:
                version = db.create_function(replacement, **kwargs)
        (request,) = server.requests

    prefix = "CREATE FUNCTION IF NOT EXISTS" if exist_ok else "CREATE FUNCTION"
    assert f'{prefix} "{stored["name"]}" FROM '.encode() in request
    assert b'"exist_ok"' not in request
    assert json.loads(version.to_canonical_json()) == stored


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("gpu_options", "expected_gpu"),
    [
        pytest.param({}, {}, id="cpu"),
        pytest.param({"gpu": True}, {"gpu": True}, id="implicit"),
        pytest.param(
            {"gpu": True, "gpu_count": 1}, {"gpu": True, "gpus_per_worker": 1}, id="one"
        ),
        pytest.param(
            {"gpu": True, "gpu_count": 2}, {"gpu": True, "gpus_per_worker": 2}, id="two"
        ),
    ],
)
async def test_function_registration_gpu_count_and_runtime_digest(
    gpu_options, expected_gpu
):
    flight = pytest.importorskip("pyarrow.flight")
    stored = _stored_function_version()

    @lancedb.function(
        name=stored["name"],
        python_version="3.12",
        input_schema=pa.schema([pa.field("value", pa.int64())]),
        output_schema=pa.int64(),
        **gpu_options,
    )
    def identity(value: pa.Array) -> pa.Array:
        return value

    class FunctionServer(flight.FlightServerBase):
        def __init__(self):
            super().__init__("grpc://127.0.0.1:0")
            self.requests = []

        def do_get(self, context, ticket):
            self.requests.append(ticket.ticket)
            return flight.RecordBatchStream(
                pa.table({"definition": [json.dumps(stored)]})
            )

    with FunctionServer() as server:
        db = await lancedb.connect_async(
            "db://test",
            api_key="test-key",
            host_override="http://localhost:10024",
            sql_host_override=f"grpc://127.0.0.1:{server.port}",
        )
        await db.create_function_async(identity)
        (request,) = server.requests

    assert b"CREATE FUNCTION" in request
    _, marker, body = request.partition(b" FROM '{")
    assert marker
    submitted, _ = json.JSONDecoder().raw_decode("{" + body.decode())
    expected_runtime = {
        "kind": "python_v2" if expected_gpu else "python",
        "python_version": "3.12",
        "environment": {"kind": "pip"},
        **expected_gpu,
    }
    assert submitted["runtime"] == expected_runtime
    canonical = json.dumps(expected_runtime, sort_keys=True, separators=(",", ":"))
    expected_digest = hashlib.sha256(canonical.encode()).hexdigest()
    assert identity.registration_request.runtime.digest == f"sha256:{expected_digest}"


@pytest.mark.parametrize(
    ("options", "declared", "effective"),
    [
        pytest.param({}, None, "per_call", id="default"),
        pytest.param(
            {"result_stability": "per_call"}, "per_call", "per_call", id="per-call"
        ),
        pytest.param(
            {"result_stability": "input_and_context"},
            "input_and_context",
            "input_and_context",
            id="input-and-context",
        ),
    ],
)
def test_result_stability_round_trips_through_function_registration(
    options, declared, effective
):
    flight = pytest.importorskip("pyarrow.flight")
    stored = _stored_function_version()

    @lancedb.function(name=stored["name"], **options)
    def identity(text: str) -> str:
        return text

    class FunctionServer(flight.FlightServerBase):
        def __init__(self):
            super().__init__("grpc://127.0.0.1:0")
            self.requests = []

        def do_get(self, context, ticket):
            _, marker, body = ticket.ticket.partition(b" FROM '{")
            assert marker
            submitted, _ = json.JSONDecoder().raw_decode("{" + body.decode())
            self.requests.append(submitted)

            if "result_stability" in submitted:
                stored["result_stability"] = submitted["result_stability"]
            stored["image"]["descriptor"]["behavior"] = {
                "result_stability": submitted.get("result_stability", "per_call"),
                "side_effects": "none",
            }
            return flight.RecordBatchStream(
                pa.table({"definition": [json.dumps(stored)]})
            )

    with FunctionServer() as server:
        db = lancedb.connect(
            "db://analytics",
            api_key="test-key",
            host_override="http://localhost:10024",
            sql_host_override=f"grpc://127.0.0.1:{server.port}",
        )
        version = db.create_function(identity)
        (submitted,) = server.requests

    if declared is None:
        assert "result_stability" not in submitted
    else:
        assert submitted["result_stability"] == declared
    assert version.result_stability == declared
    assert version.image.descriptor["behavior"] == {
        "result_stability": effective,
        "side_effects": "none",
    }


@pytest.mark.parametrize("result_stability", ["always", "PER_CALL", "", None, True])
def test_function_rejects_invalid_result_stability(result_stability):
    with pytest.raises(
        ValueError, match="result_stability.*per_call.*input_and_context"
    ):

        @lancedb.function(result_stability=result_stability)
        def identity(text: str) -> str:
            return text


@pytest.mark.asyncio
async def test_blob_writer_paths_round_trip_through_function_registration():
    flight = pytest.importorskip("pyarrow.flight")
    stored = _stored_function_version()
    expected_paths = [[{"field": "item"}], [{"field": "variants"}, "item"]]
    output_schema = pa.schema(
        [
            BlobWriter.field("item"),
            pa.field("variants", pa.list_(BlobWriter.field("asset"))),
            pa.field("checksum", pa.binary(), nullable=False),
        ]
    )

    @function(name=stored["name"], output_schema=output_schema)
    def render(text: str):
        with BlobWriter.open() as output:
            output.write(text.encode())
        return {"item": output, "variants": [b"", None], "checksum": b""}

    expected_output = json.loads(
        render.registration_request.signature.output.to_canonical_json()
    )
    assert expected_output["kind"] == "named_struct_blob_writer"
    assert expected_output["blob_writer_paths"] == expected_paths
    stored["signature"] = {
        "inputs": [{"name": "text", "arrow_type": "utf8", "nullable": False}],
        "output": expected_output,
    }

    class FunctionServer(flight.FlightServerBase):
        def __init__(self):
            super().__init__("grpc://127.0.0.1:0")
            self.requests = []

        def do_get(self, context, ticket):
            self.requests.append(ticket.ticket)
            return flight.RecordBatchStream(
                pa.table({"definition": [json.dumps(stored)]})
            )

    with FunctionServer() as server:
        db = await lancedb.connect_async(
            "db://analytics",
            api_key="test-key",
            host_override="http://localhost:10024",
            sql_host_override=f"grpc://127.0.0.1:{server.port}",
        )
        job = await db.create_function_async(render)
        version = await job.wait()
        (request,) = server.requests

    assert b"CREATE FUNCTION" in request
    _, marker, body = request.partition(b" FROM '{")
    assert marker
    submitted, _ = json.JSONDecoder().raw_decode("{" + body.decode(errors="replace"))
    assert submitted["signature"]["output"] == expected_output
    assert (
        json.loads(version.to_canonical_json())["signature"]["output"]
        == expected_output
    )
    application = version(text=lancedb.col("text")).rename(columns={"item": "payload"})
    assert json.loads(application.to_canonical_json())["output"] == expected_output
    assert application.columns == {"item": "payload"}


@pytest.mark.asyncio
@pytest.mark.parametrize("with_primary", [False, True])
async def test_function_index_inspection_is_separate_from_registration(with_primary):
    flight = pytest.importorskip("pyarrow.flight")
    primary = "https://primary.example/simple/"
    extra = "https://extra.example/simple/"
    stored = _stored_function_version()
    name = stored["name"]

    def scale(value: float) -> float:
        return 2 * value

    authored = function(name=name, pip=["example==1.0"], python_version="3.12")(scale)
    request = authored.registration_request
    expected_runtime = {
        "kind": "python",
        "python_version": "3.12",
        "environment": {"kind": "pip", "packages": ["example==1.0"]},
    }
    stored["runtime"] = json.loads(request.runtime.to_canonical_json())
    build = {"extra_index_urls": [extra]}
    if with_primary:
        build["index_url"] = primary
    stored["runtime"]["environment"]["build"] = build
    stored["runtime_digest"] = "sha256:" + "1" * 64
    stored["resolved_environment"] = {
        "packages": [],
        "provenance": {"configured_index_urls": [extra]},
    }

    class FunctionServer(flight.FlightServerBase):
        def __init__(self):
            super().__init__("grpc://127.0.0.1:0")
            self.requests = []

        def do_get(self, context, ticket):
            self.requests.append(ticket.ticket)
            if b"DESCRIBE FUNCTION" in ticket.ticket:
                assert b"FORMAT JSON" in ticket.ticket
                return flight.RecordBatchStream(
                    pa.table(
                        {"description": [json.dumps(stored)]}
                    ).replace_schema_metadata({b"lancedb.describe.format": b"json"})
                )
            return flight.RecordBatchStream(
                pa.table({"definition": [json.dumps(stored)]})
            )

    class IndexedDefinition(FunctionDefinition):
        def bind_secrets(self, secrets):
            payload = json.loads(super().bind_secrets(secrets).to_canonical_json())
            payload["runtime"]["environment"]["build"] = build
            return FunctionRegistrationRequest.from_json(json.dumps(payload))

    definition = IndexedDefinition(
        scale,
        name=name,
        input_schema=None,
        output_schema=None,
        pip=("example==1.0",),
        env={},
        python_version="3.12",
    )

    with FunctionServer() as server:
        options = {
            "api_key": "test-key",
            "host_override": "http://127.0.0.1:1",
            "sql_host_override": f"grpc://127.0.0.1:{server.port}",
        }
        db = lancedb.connect("db://analytics", **options)
        async_db = await lancedb.connect_async("db://analytics", **options)

        message = r"runtime\.environment\.build is unsupported"
        with pytest.raises(TypeError, match=message):
            db.create_function(definition)
        with pytest.raises(TypeError, match=message):
            await async_db.create_function_async(definition)
        assert server.requests == []

        version = db.get_function(name, version=1)
        assert await async_db.get_function(name, version="1") == version
        assert all(
            f"DESCRIBE FUNCTION \"{name}\" WITH (version = '1') FORMAT JSON".encode()
            in ticket
            for ticket in server.requests
        )
        assert len(server.requests) == 2
        assert version.runtime_digest == stored["runtime_digest"]
        assert version.resolved_environment.provenance.configured_index_urls == (extra,)
        canonical = version.to_canonical_json()
        encoded = json.loads(canonical)
        assert FunctionVersion.from_json(canonical) == version
        if with_primary:
            assert version.runtime.environment.build.index_url == primary
            assert encoded["runtime"]["environment"]["build"] == {"index_url": primary}
        else:
            assert version.runtime.environment.build is None
            assert "build" not in encoded["runtime"]["environment"]
        with pytest.raises(TypeError, match="runtime metadata is for inspection only"):
            FunctionRegistrationRequest.model_validate(
                {**request.model_dump(), "runtime": version.runtime}
            )
        with pytest.raises(TypeError, match="runtime metadata is for inspection only"):
            request.model_copy(update={"runtime": version.runtime}).to_canonical_json()

        job = await async_db.create_function_async(authored, refresh_lock=True)
        assert await job.wait() == version
        _, marker, body = server.requests[-1].partition(b" FROM '{")
        assert marker
        sent, _ = json.JSONDecoder().raw_decode("{" + body.decode(errors="replace"))
        assert sent["refresh_lock"] is True
        assert sent["runtime"] == expected_runtime
