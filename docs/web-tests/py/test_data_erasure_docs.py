# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import asyncio
import json
import re
import runpy
import textwrap
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[3]
DELETE_DOC = ROOT / "docs" / "web" / "ingestion" / "delete.mdx"
SNIPPETS = ROOT / "docs" / "web" / "snippets" / "ingestion_examples.mdx"


def _erasure_section() -> str:
    text = DELETE_DOC.read_text(encoding="utf-8")
    assert "{#permanent-erasure}" in text, (
        "delete.mdx does not document permanent erasure"
    )
    section = text.split("{#permanent-erasure}", 1)[1]
    return section.split("\n## ", 1)[0]


def test_permanent_erasure_guidance_covers_storage_limits():
    section = _erasure_section()
    required_topics = [
        "materialize_deletions_threshold",
        "cleanup_older_than",
        "delete_unverified",
        "7 days",
        "tagged",
        "vector",
        "full-text",
        "scalar",
        "stable row IDs",
        "LanceDB Embedded",
        "LanceDB Enterprise",
        "compact_async",
        "cleanup_async",
        "Object storage versioning",
        "backups",
        "clones",
        "branches",
        "Shared Managed blob packs",
        "independent table",
        "Verify physical removal",
    ]
    missing = [topic for topic in required_topics if topic not in section]
    assert not missing, "Permanent erasure guidance is missing: " + ", ".join(missing)


def test_embedded_permanent_erasure_example_sets_zero_threshold():
    doc = DELETE_DOC.read_text(encoding="utf-8")
    assert "{PyPermanentEraseDeletedRows}" in doc

    match = re.search(
        r"export const PyPermanentEraseDeletedRows = (.*?);\n",
        SNIPPETS.read_text(encoding="utf-8"),
        re.DOTALL,
    )
    assert match, "missing PyPermanentEraseDeletedRows snippet"
    snippet = json.loads(match.group(1))
    assert '"materialize_deletions": True' in snippet
    assert '"materialize_deletions_threshold": 0' in snippet
    assert "cleanup_older_than" in snippet


def _enterprise_python_example(title: str) -> str:
    section = _erasure_section().split("### LanceDB Enterprise", 1)[1]
    match = re.search(
        rf'^```python {title} icon="python"\n(.*?)^```$',
        section,
        re.MULTILINE | re.DOTALL,
    )
    assert match, f"missing Enterprise {title} example"
    return match.group(1)


@pytest.mark.parametrize("title", ["Python", "Python async"])
@pytest.mark.parametrize(
    ("compaction_overrides", "cleanup_overrides", "pending"),
    [
        ({}, {}, None),
        ({"more_work": True}, {}, "compaction"),
        ({"partial_commit": True}, {}, "compaction"),
        ({"rows_failed": 1}, {}, "compaction"),
        ({}, {"failed_deletes": 1}, "cleanup"),
        ({}, {"failed_deletes": None}, "cleanup"),
        (
            {},
            {
                "statistics_complete": False,
                "old_versions": None,
                "bytes_removed": None,
                "failed_deletes": None,
            },
            "cleanup",
        ),
    ],
)
def test_enterprise_examples_stop_when_erasure_is_pending(
    title, compaction_overrides, cleanup_overrides, pending
):
    # Load the pure-Python result models from this checkout. The example runs
    # against job doubles, with no native extension or Enterprise deployment.
    sdk = ROOT / "python" / "python" / "lancedb"
    compaction_result = runpy.run_path(str(sdk / "compaction.py"))["CompactionResult"]
    cleanup_result = runpy.run_path(str(sdk / "cleanup.py"))["CleanupResult"]
    compaction = compaction_result.from_json(
        json.dumps(
            {
                "partial_commit": False,
                "rows_succeeded": 5,
                "rows_failed": 0,
                "completion_percentage": 100,
            }
            | compaction_overrides
        )
    )
    cleanup = cleanup_result.from_json(
        json.dumps(
            {
                "format_version": 1,
                "min_age_seconds": 0,
                "statistics_complete": True,
                "old_versions": 1,
                "bytes_removed": 128,
                "failed_deletes": 0,
            }
            | cleanup_overrides
        )
    )

    is_async = title == "Python async"
    calls = []

    def sdk_method(fn):
        if not is_async:
            return fn

        async def invoke(*args, **kwargs):
            return fn(*args, **kwargs)

        return invoke

    def compact_async():
        calls.append("compact")
        return SimpleNamespace(wait=sdk_method(lambda: compaction))

    def cleanup_async(*, min_age_seconds):
        calls.append(("cleanup", min_age_seconds))
        return SimpleNamespace(wait=sdk_method(lambda: cleanup))

    scope = {
        "table": SimpleNamespace(
            compact_async=sdk_method(compact_async),
            cleanup_async=sdk_method(cleanup_async),
        ),
    }
    example = _enterprise_python_example(title)

    def run_example():
        if is_async:
            exec("async def run():\n" + textwrap.indent(example, "    "), scope)  # noqa: S102
            asyncio.run(scope["run"]())
        else:
            exec(example, scope)  # noqa: S102

    if pending:
        with pytest.raises(RuntimeError, match=f"Erasure pending: {pending}"):
            run_example()
    else:
        run_example()

    expected = ["compact"]
    if pending != "compaction":
        expected.append(("cleanup", 0))
    assert calls == expected
