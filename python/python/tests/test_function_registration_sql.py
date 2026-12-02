# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import socket

import pytest

import lancedb
from lancedb.functions import function
from lancedb.remote.errors import SqlError


@function
def identity(value: int) -> int:
    return value


@pytest.mark.parametrize("sql_host_override", [None, "grpc://127.0.0.1/bad-path"])
def test_function_registration_sql_address(sql_host_override):
    db = lancedb.connect(
        "db://catalog",
        api_key="test-key",
        host_override="https://127.0.0.1",
        sql_host_override=sql_host_override,
    )
    with pytest.raises(ValueError) as query_error:
        db.execute_query("SELECT 1")
    with pytest.raises(ValueError) as registration_error:
        db.create_function(identity)

    assert type(registration_error.value) is type(query_error.value)
    assert registration_error.value.__cause__ is query_error.value.__cause__
    assert "Public SQL" not in str(query_error.value)
    if sql_host_override is None:
        assert "sql_host_override is required" in str(query_error.value)
        assert str(registration_error.value).startswith(str(query_error.value))
        assert "Public SQL or PrivateLink SQL" in str(registration_error.value)
    else:
        assert str(registration_error.value) == str(query_error.value)


@pytest.mark.asyncio
async def test_function_registration_unreachable_sql():
    # Hold the port open without listening so another process cannot claim it.
    # Depending on the OS, connecting to this port is refused or times out.
    connect_error = (
        r"(?i)request_id=[0-9a-f-]{36}\): "
        r"(?:transport error: [^\n]*(?:refused|deadline has elapsed)"
        r"|SQL connection timed out)"
    )
    with socket.socket() as sql_socket:
        sql_socket.bind(("127.0.0.1", 0))
        db = await lancedb.connect_async(
            "db://catalog",
            api_key="test-key",
            host_override="https://127.0.0.1",
            sql_host_override=f"grpc://127.0.0.1:{sql_socket.getsockname()[1]}",
            client_config={"timeout_config": {"connect_timeout": 5}},
        )
        with pytest.raises(RuntimeError, match=connect_error) as exc:
            await db.create_function_async(identity)
        assert type(exc.value) is RuntimeError
        assert exc.value.__cause__ is None
        assert "Public SQL or PrivateLink SQL" in str(exc.value)
        with pytest.raises(RuntimeError, match=connect_error) as exc:
            await db.execute_query("SELECT 1")
        assert "Public SQL" not in str(exc.value)


@pytest.mark.parametrize(
    ("exception_type", "grpc_code"),
    [("FlightUnauthenticatedError", 16), ("FlightUnavailableError", 14)],
)
def test_function_registration_preserves_flight_status(exception_type, grpc_code):
    flight = pytest.importorskip("pyarrow.flight")
    error = getattr(flight, exception_type)

    class RejectRegistration(flight.FlightServerBase):
        def do_get(self, context, ticket):
            assert b'CREATE FUNCTION "identity" FROM' in ticket.ticket
            raise error("registration rejected by Flight server")

    with RejectRegistration("grpc://127.0.0.1:0") as server:
        db = lancedb.connect(
            "db://catalog",
            api_key="test-key",
            host_override="https://127.0.0.1",
            sql_host_override=f"grpc://127.0.0.1:{server.port}",
        )
        with pytest.raises(SqlError) as exc:
            db.create_function(identity)
        assert exc.value.grpc_code == grpc_code
        assert "registration rejected by Flight server" in str(exc.value)
        assert "Public SQL" not in str(exc.value)
