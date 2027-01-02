# FTS compatibility fixture

`fts_0_37_1.zip` contains two four-row tables built by the released LanceDB
Embedded 0.37.1 wheel. Both use the old Snowball stemmer. `defaults` uses `FTS()`;
`custom` uses `FTS(with_position=True, remove_stop_words=False)` and a custom
index name. The fixture tests the rebuild recipes in the Python API reference
without requiring an older wheel or network access during tests.

To regenerate it, install `lancedb==0.37.1` in a separate Python 3.11 environment
and run the following from this directory. Do not generate it with the current
development version: that would replace the old indexed stems.

```python
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZIP_DEFLATED, ZipFile

import lancedb
from lancedb.index import FTS

assert lancedb.__version__ == "0.37.1"

rows = [
    {"text": "The university opens at nine."},
    {"text": "International orders take ten days."},
    {"text": "Our organic coffee is back."},
    {"text": "The school opens at eight."},
]
with TemporaryDirectory() as directory:
    db = lancedb.connect(directory)
    defaults = db.create_table("defaults", rows)
    defaults.create_index("text", config=FTS())
    custom = db.create_table("custom", rows)
    custom.create_index(
        "text",
        config=FTS(with_position=True, remove_stop_words=False),
        name="text_fts",
    )
    for table in [defaults, custom]:
        for word in ["university", "international", "organic", "school"]:
            assert len(table.search(word, query_type="fts").to_list()) == 1
    with ZipFile("fts_0_37_1.zip", "w", ZIP_DEFLATED) as archive:
        for path in sorted(Path(directory).rglob("*")):
            if path.is_file() and "_transactions" not in path.parts:
                archive.write(path, path.relative_to(directory))
```
