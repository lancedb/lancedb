# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import json
import re
from pathlib import Path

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


def test_gdpr_article_17_permanent_erasure_guidance():
    section = _erasure_section()
    required_topics = [
        "GDPR Article 17",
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
        "bucket versioning",
        "backups",
        "clones",
        "branches",
        "schedule",
    ]
    missing = [topic for topic in required_topics if topic not in section]
    assert not missing, (
        "GDPR Article 17 permanent erasure guidance is missing: " + ", ".join(missing)
    )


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
