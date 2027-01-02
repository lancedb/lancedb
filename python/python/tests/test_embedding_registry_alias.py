# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

from lancedb.embeddings.base import EmbeddingFunctionConfig, TextEmbeddingFunction
from lancedb.embeddings.registry import EmbeddingFunctionRegistry


def test_metadata_uses_only_the_concrete_embedding_class_alias():
    registry = EmbeddingFunctionRegistry()

    @registry.register("parent")
    class ParentEmbedding(TextEmbeddingFunction):
        def ndims(self):
            return 1

        def generate_embeddings(self, texts):
            return [[1.0] for _ in texts]

    class ChildEmbedding(ParentEmbedding):
        pass

    def metadata_name(cls):
        config = EmbeddingFunctionConfig(
            source_column="text", vector_column="vector", function=cls.create()
        )
        return registry.function_to_metadata(config)["name"]

    assert metadata_name(ParentEmbedding) == "parent"
    assert metadata_name(ChildEmbedding) == "ChildEmbedding"

    registry.register("child")(ChildEmbedding)
    assert metadata_name(ChildEmbedding) == "child"
    assert metadata_name(ParentEmbedding) == "parent"
