# VoyageAI Embeddings : Multimodal

VoyageAI embeddings can also be used to embed both text and image data, only some of the models support image data and you can check the list
under [https://docs.voyageai.com/docs/multimodal-embeddings](https://docs.voyageai.com/docs/multimodal-embeddings)

Supported multimodal models:

- `voyage-multimodal-3` - 1024 dimensions (text + images)
- `voyage-multimodal-3.5` - Flexible dimensions (256, 512, 1024 default, 2048). Supports text, images, and video.

### Video Support (voyage-multimodal-3.5)

The `voyage-multimodal-3.5` model supports video input through:
- Video URLs (`.mp4`, `.webm`, `.mov`, `.avi`, `.mkv`, `.m4v`)
- Video file paths

Constraints: Max 20MB video size.

GIFs are sent as images, not as video. For a GIF file path, only the first frame is used.

Supported parameters (to be passed in `create` method) are:

| Parameter | Type | Default Value           | Description                               |
|---|---|-------------------------|-------------------------------------------|
| `name` | `str` | `"voyage-multimodal-3"` | The model ID of the VoyageAI model to use |
| `output_dimension` | `int` | `None` | Output dimension for voyage-multimodal-3.5. Valid: 256, 512, 1024, 2048 |

Voyage AI requires image URLs to return a `Content-Length` header. See the
[multimodal embeddings guide](https://docs.voyageai.com/docs/multimodal-embeddings).

```python
import os
from io import BytesIO
from tempfile import mkdtemp

import pandas as pd
import requests
from PIL import Image

import lancedb
from lancedb.pydantic import LanceModel, Vector
from lancedb.embeddings import get_registry

os.environ['VOYAGE_API_KEY'] = 'YOUR_VOYAGE_API_KEY'

db = lancedb.connect(mkdtemp(prefix="lancedb-voyageai-"))
voyageai = get_registry().get("voyageai")
url_embedding = voyageai.create(name="voyage-multimodal-3")
bytes_embedding = voyageai.create(name="voyage-multimodal-3")


class Images(LanceModel):
    label: str
    image_uri: str = url_embedding.SourceField()
    image_bytes: bytes = bytes_embedding.SourceField()
    vector: Vector(url_embedding.ndims()) = url_embedding.VectorField()
    vec_from_bytes: Vector(bytes_embedding.ndims()) = bytes_embedding.VectorField()


table = db.create_table("images", schema=Images)
labels = ["cat", "dog", "horse"]
uris = [
    "https://raw.githubusercontent.com/scikit-image/scikit-image/v0.25.2/skimage/data/chelsea.png",
    "https://raw.githubusercontent.com/pytorch/vision/v0.24.0/gallery/assets/dog1.jpg",
    "https://raw.githubusercontent.com/scikit-image/scikit-image/v0.25.2/skimage/data/horse.png",
]
images_bytes = []
for uri in uris:
    response = requests.get(uri, timeout=30)
    response.raise_for_status()
    images_bytes.append(response.content)
table.add(
    pd.DataFrame({"label": labels, "image_uri": uris, "image_bytes": images_bytes})
)
```
Now we can search using text from both the default vector column and the custom vector column
```python

# text search
for column in ("vector", "vec_from_bytes"):
    result = (
        table.search("man's best friend", vector_column_name=column)
        .limit(1)
        .to_pydantic(Images)[0]
    )
    print(result.label)

```

Because we're using a multi-modal embedding function, we can also search using images

```python
# image search
with Image.open(BytesIO(images_bytes[1])) as query_image:
    for column in ("vector", "vec_from_bytes"):
        result = (
            table.search(query_image, vector_column_name=column)
            .limit(1)
            .to_pydantic(Images)[0]
        )
        print(result.label)

```
