# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""Read the options of embedding functions that the Node.js SDK stored."""

from typing import Dict, Optional

# Python names of the options that the built-in functions of Node.js store. None
# marks an option that Python can leave out without changing a vector.
_NODE_OPTIONS: Dict[str, Dict[str, Optional[str]]] = {
    "openai": {"model": "name", "apiKey": "api_key"},
    # Python takes the vector size from the model.
    "huggingface": {"model": "name", "ndims": None},
    # Python takes the key from VOYAGE_API_KEY.
    "voyageai": {"model": "name", "apiKey": None},
}
_NODE_DEFAULT_MODELS = {
    "openai": "text-embedding-ada-002",
    "huggingface": "Xenova/all-MiniLM-L6-v2",
    "voyageai": "voyage-3",
}
UNSUPPORTED_NODE_OPTIONS = "unsupported Node.js options"


def from_node_options(name: str, options: dict) -> dict:
    """Translate the options of a function that Node.js wrote to table metadata.

    Python ignores options that it does not know, so an untranslated `model` would
    silently embed with the default model. Options without a Python equivalent are
    listed under one key, and `_restore` returns a function that refuses to embed.
    """
    names = _NODE_OPTIONS.get(name)
    if names is None:
        # Your own function defines its options.
        return options
    translated = {"name": _NODE_DEFAULT_MODELS[name]}
    unsupported = []
    for option, value in options.items():
        if value is None:
            continue
        if option not in names:
            unsupported.append(option)
        elif names[option] is not None:
            translated[names[option]] = value
    model = str(translated["name"])
    if name == "voyageai" and ("multimodal" in model or model.startswith("$var:")):
        # Python embeds the image or video behind a URL, Node.js the URL as text.
        # A variable can name such a model, and is resolved later.
        unsupported.append(f"model {model}")
    if unsupported:
        # A tuple can't come from JSON, so stored options never look like this.
        translated[UNSUPPORTED_NODE_OPTIONS] = tuple(unsupported)
    return translated
