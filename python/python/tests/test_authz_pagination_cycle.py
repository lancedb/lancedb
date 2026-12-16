# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import json
from unittest.mock import AsyncMock

import pytest

from lancedb.authz import AsyncAuthorization, Authorization


@pytest.mark.asyncio
@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize(
    "method_name, key, fields",
    [
        ("list_acls", "entries", {"object": "system", "privilege": "PRIVILEGE20"}),
        ("list_role_bindings", "bindings", {"role": "reader"}),
    ],
)
@pytest.mark.parametrize(
    "tokens",
    [
        ("tok-a", "tok-b", "tok-a"),
        ("tok-a", "tok-a"),
        ("tok-a", "tok-b", None),
        ("tok-a", "tok-b", ""),
    ],
    ids=["multi-page-cycle", "self-cycle", "none", "empty"],
)
async def test_authorization_pagination(asynchronous, method_name, key, fields, tokens):
    requests = []

    async def page(request):
        index = len(requests)
        if index == len(tokens):
            pytest.fail("Authorization listing requested a page after termination")
        requests.append(json.loads(request).get("continuation_token"))
        return json.dumps(
            {
                key: [
                    {
                        **fields,
                        "subject_id": "p:alice",
                        "subject_name": f"Page {index}",
                    }
                ],
                "continuation_token": tokens[index],
            }
        )

    inner = AsyncMock()
    getattr(inner, method_name).side_effect = page
    async_authz = AsyncAuthorization(inner)
    authz = async_authz if asynchronous else Authorization(async_authz)

    async def collect():
        iterator = getattr(authz, method_name)()
        return [item async for item in iterator] if asynchronous else list(iterator)

    if tokens[-1]:
        with pytest.raises(
            RuntimeError,
            match="Authorization listing returned a repeated continuation token",
        ):
            await collect()
    else:
        results = await collect()
        assert [item.subject_name for item in results] == [
            f"Page {index}" for index in range(len(tokens))
        ]
    assert requests == [None, *tokens[:-1]]


@pytest.mark.asyncio
async def test_authorization_pagination_cycles_to_initial_token():
    method = AsyncMock(
        side_effect=[
            json.dumps({"entries": [], "continuation_token": "tok-next"}),
            json.dumps({"entries": [], "continuation_token": "tok-initial"}),
        ]
    )
    pages = AsyncAuthorization(AsyncMock())._pages(
        method, {"continuation_token": "tok-initial"}, "entries", None
    )

    with pytest.raises(
        RuntimeError,
        match="Authorization listing returned a repeated continuation token",
    ):
        async for _ in pages:
            pytest.fail("Expected empty pages")

    assert [
        json.loads(call.args[0])["continuation_token"]
        for call in method.await_args_list
    ] == ["tok-initial", "tok-next"]
