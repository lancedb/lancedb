# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import subprocess
import unittest
from unittest.mock import patch

import verify_pypi

EXPECTED = {"cli.whl": "a" * 64, "cli.tar.gz": "b" * 64}


def metadata(files):
    return {
        "urls": [
            {"filename": name, "digests": {"sha256": digest}}
            for name, digest in files.items()
        ]
    }


class VerifyPyPITest(unittest.TestCase):
    def setUp(self):
        self.fetch = self.enterContext(patch.object(verify_pypi, "fetch_metadata"))
        self.sleep = self.enterContext(patch.object(verify_pypi.time, "sleep"))

    def test_complete_metadata(self):
        self.fetch.return_value = metadata(EXPECTED)
        verify_pypi.verify("0.42.1", EXPECTED)
        self.fetch.assert_called_once_with("0.42.1")
        self.sleep.assert_not_called()

    def test_partial_metadata_then_complete(self):
        self.fetch.side_effect = [metadata({"cli.whl": "a" * 64}), metadata(EXPECTED)]
        verify_pypi.verify("0.42.1", EXPECTED)
        self.assertEqual(self.fetch.call_count, 2)
        self.sleep.assert_called_once_with(verify_pypi.RETRY_DELAY)

    def test_mismatch_is_fatal_even_when_another_file_is_missing(self):
        self.fetch.return_value = metadata({"cli.tar.gz": "c" * 64})
        with self.assertRaisesRegex(SystemExit, r"cli\.tar\.gz: SHA-256 mismatch"):
            verify_pypi.verify("0.42.1", EXPECTED)
        self.fetch.assert_called_once_with("0.42.1")
        self.sleep.assert_not_called()

    def test_persistent_missing_file_exhausts_budget(self):
        self.fetch.return_value = metadata({"cli.whl": "a" * 64})
        with self.assertRaisesRegex(SystemExit, r"missing from PyPI: cli\.tar\.gz"):
            verify_pypi.verify("0.42.1", EXPECTED)
        self.assertEqual(self.fetch.call_count, verify_pypi.MAX_ATTEMPTS)
        self.assertEqual(self.sleep.call_count, verify_pypi.MAX_ATTEMPTS - 1)

    def test_transient_request_error(self):
        self.fetch.side_effect = [
            subprocess.CalledProcessError(22, "curl"),
            metadata(EXPECTED),
        ]
        verify_pypi.verify("0.42.1", EXPECTED)
        self.sleep.assert_called_once_with(verify_pypi.RETRY_DELAY)
