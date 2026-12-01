# TwelveLabs Marengo embeddings

This provider uses Marengo 3.0 through Embed API v2 to generate
512-dimensional text and image embeddings in a shared space.
See the [TwelveLabs API reference](https://docs.twelvelabs.io/v1.3/api-reference/create-embeddings-v2).

Set the `TWELVELABS_API_KEY` environment variable before embedding. The `name`
parameter of `create()` defaults to `"marengo3.0"`.

Source and query inputs may be text (`str`), a public HTTP(S) image URL (`str`),
a local image path (`pathlib.Path`), image `bytes`, or a `PIL.Image.Image`. Use
JPEG or PNG for URLs, paths, and bytes. The provider encodes Pillow images as
PNG and preserves transparency. See the
[Marengo 3.0 image requirements](https://docs.twelvelabs.io/v1.3/docs/concepts/models/marengo/marengo-3-0#image-file-requirements).

## Example

```python
import os

import lancedb
from lancedb.pydantic import LanceModel, Vector
from lancedb.embeddings import get_registry

os.environ["TWELVELABS_API_KEY"] = "YOUR_TWELVELABS_API_KEY"

db = lancedb.connect(".lancedb")
func = get_registry().get("twelvelabs").create(name="marengo3.0")


class Images(LanceModel):
    label: str
    image_uri: str = func.SourceField()  # image uri as the source
    vector: Vector(func.ndims()) = func.VectorField()  # vector column


table = db.create_table("images", schema=Images, mode="overwrite")
table.add(
    [
        {"label": "cat", "image_uri": "http://farm1.staticflickr.com/53/167798175_7c7845bbbd_z.jpg"},
        {"label": "dog", "image_uri": "http://farm9.staticflickr.com/8387/8602747737_2e5c2a45d4_z.jpg"},
    ]
)
```

Because Marengo is multimodal, we can search the image column with a text query:

```python
result = table.search("man's best friend").limit(1).to_pydantic(Images)[0]
print(result.label)  # prints "dog"
```
