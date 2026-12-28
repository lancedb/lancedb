# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""
Tests for S3 bucket names containing dots.

Related issue: https://github.com/lancedb/lancedb/issues/1898

These tests validate the early error checking for S3 bucket names with dots.
When validation succeeds, eager namespace initialization may still fail later
because these tests intentionally do not provide real S3 credentials.
"""

import os

import pytest
import lancedb

# Test URIs
BUCKET_WITH_DOTS = "s3://my.bucket.name/path"
BUCKET_WITH_DOTS_AND_REGION = ("s3://my.bucket.name", {"region": "us-east-1"})
BUCKET_WITH_DOTS_AND_AWS_REGION = ("s3://my.bucket.name", {"aws_region": "us-east-1"})
BUCKET_WITHOUT_DOTS = "s3://my-bucket/path"

# Each of these gives the storage layer a region or an endpoint, so it never
# tries to detect the region from the bucket name.
REGION_OR_ENDPOINT = [
    pytest.param({"AWS_REGION": "us-east-1"}, {}, id="option-AWS_REGION"),
    pytest.param({"endpoint": "http://127.0.0.1:1"}, {}, id="option-endpoint"),
    pytest.param(
        {"AWS_ENDPOINT_URL": "http://127.0.0.1:1"}, {}, id="option-AWS_ENDPOINT_URL"
    ),
    pytest.param(None, {"AWS_REGION": "us-east-1"}, id="env-AWS_REGION"),
    pytest.param(
        {"timeout": "5s"},
        {"AWS_ENDPOINT_URL_S3": "http://127.0.0.1:1"},
        id="env-AWS_ENDPOINT_URL_S3",
    ),
]

EMPTY_REGION_OR_ENDPOINT = [
    pytest.param({"region": ""}, {}, id="option-region"),
    pytest.param({"endpoint": ""}, {}, id="option-endpoint"),
    pytest.param(None, {"AWS_REGION": ""}, id="env-AWS_REGION"),
]


@pytest.fixture(autouse=True)
def clean_aws_env(monkeypatch):
    for key in list(os.environ):
        if key.upper().startswith("AWS_") or key.lower() in ("region", "endpoint"):
            monkeypatch.delenv(key)
    # Fixed credentials keep the credential chain from querying the metadata service.
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "test")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "test")


def assert_not_rejected_for_bucket_dots(connect):
    try:
        connect()
    except (ValueError, RuntimeError) as err:
        assert_not_bucket_dots_error(err)


def assert_not_bucket_dots_error(err):
    message = str(err)
    assert "contains dots" not in message
    if isinstance(err, RuntimeError):
        assert "Generic S3 error:" in message
        assert "Failed to resolve region for bucket" in message


class TestS3BucketWithDotsSync:
    """Tests for connect()."""

    def test_bucket_with_dots_requires_region(self):
        with pytest.raises(ValueError, match="contains dots"):
            lancedb.connect(BUCKET_WITH_DOTS)

    def test_bucket_with_dots_and_region_is_not_rejected(self):
        uri, opts = BUCKET_WITH_DOTS_AND_REGION
        assert_not_rejected_for_bucket_dots(
            lambda: lancedb.connect(uri, storage_options=opts)
        )

    def test_bucket_with_dots_and_aws_region_is_not_rejected(self):
        uri, opts = BUCKET_WITH_DOTS_AND_AWS_REGION
        assert_not_rejected_for_bucket_dots(
            lambda: lancedb.connect(uri, storage_options=opts)
        )

    @pytest.mark.parametrize("options, env", REGION_OR_ENDPOINT)
    def test_bucket_with_dots_and_region_or_endpoint_is_not_rejected(
        self, monkeypatch, options, env
    ):
        for key, value in env.items():
            monkeypatch.setenv(key, value)
        assert_not_rejected_for_bucket_dots(
            lambda: lancedb.connect(BUCKET_WITH_DOTS, storage_options=options)
        )

    @pytest.mark.parametrize("options, env", EMPTY_REGION_OR_ENDPOINT)
    def test_bucket_with_dots_and_empty_value_requires_region(
        self, monkeypatch, options, env
    ):
        for key, value in env.items():
            monkeypatch.setenv(key, value)
        with pytest.raises(ValueError, match="contains dots"):
            lancedb.connect(BUCKET_WITH_DOTS, storage_options=options)

    def test_bucket_with_dots_and_default_region_requires_region(self, monkeypatch):
        # Lance does not use AWS_DEFAULT_REGION to skip region detection.
        monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
        with pytest.raises(ValueError, match="contains dots"):
            lancedb.connect(BUCKET_WITH_DOTS)

    def test_bucket_without_dots_is_not_rejected(self):
        assert_not_rejected_for_bucket_dots(
            lambda: lancedb.connect(BUCKET_WITHOUT_DOTS)
        )


class TestS3BucketWithDotsAsync:
    """Tests for connect_async()."""

    @pytest.mark.asyncio
    async def test_bucket_with_dots_requires_region(self):
        with pytest.raises(ValueError, match="contains dots"):
            await lancedb.connect_async(BUCKET_WITH_DOTS)

    @pytest.mark.asyncio
    async def test_bucket_with_dots_and_region_is_not_rejected(self):
        uri, opts = BUCKET_WITH_DOTS_AND_REGION
        try:
            await lancedb.connect_async(uri, storage_options=opts)
        except (ValueError, RuntimeError) as err:
            assert_not_bucket_dots_error(err)

    @pytest.mark.asyncio
    async def test_bucket_with_dots_and_aws_region_is_not_rejected(self):
        uri, opts = BUCKET_WITH_DOTS_AND_AWS_REGION
        try:
            await lancedb.connect_async(uri, storage_options=opts)
        except (ValueError, RuntimeError) as err:
            assert_not_bucket_dots_error(err)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("options, env", REGION_OR_ENDPOINT)
    async def test_bucket_with_dots_and_region_or_endpoint_is_not_rejected(
        self, monkeypatch, options, env
    ):
        for key, value in env.items():
            monkeypatch.setenv(key, value)
        try:
            await lancedb.connect_async(BUCKET_WITH_DOTS, storage_options=options)
        except (ValueError, RuntimeError) as err:
            assert_not_bucket_dots_error(err)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("options, env", EMPTY_REGION_OR_ENDPOINT)
    async def test_bucket_with_dots_and_empty_value_requires_region(
        self, monkeypatch, options, env
    ):
        for key, value in env.items():
            monkeypatch.setenv(key, value)
        with pytest.raises(ValueError, match="contains dots"):
            await lancedb.connect_async(BUCKET_WITH_DOTS, storage_options=options)

    @pytest.mark.asyncio
    async def test_bucket_with_dots_and_default_region_requires_region(
        self, monkeypatch
    ):
        monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
        with pytest.raises(ValueError, match="contains dots"):
            await lancedb.connect_async(BUCKET_WITH_DOTS)

    @pytest.mark.asyncio
    async def test_bucket_without_dots_is_not_rejected(self):
        try:
            await lancedb.connect_async(BUCKET_WITHOUT_DOTS)
        except (ValueError, RuntimeError) as err:
            assert_not_bucket_dots_error(err)
