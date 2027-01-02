# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

from dataclasses import dataclass
import json
import sys
from typing import Any, Dict, List, Literal, Optional, Union

from ._lancedb import (
    IndexConfig,
)
from .query import DocumentGranularity
from .types import BaseTokenizerType

lang_mapping = {
    "ar": "Arabic",
    "da": "Danish",
    "du": "Dutch",
    "nl": "Dutch",
    "en": "English",
    "fi": "Finnish",
    "fr": "French",
    "de": "German",
    "gr": "Greek",
    "el": "Greek",
    "hu": "Hungarian",
    "it": "Italian",
    "no": "Norwegian",
    "pt": "Portuguese",
    "ro": "Romanian",
    "ru": "Russian",
    "es": "Spanish",
    "sv": "Swedish",
    "ta": "Tamil",
    "tr": "Turkish",
}


@dataclass
class BTree:
    """Describes a btree index configuration

    A btree index is an index on scalar columns.  The index stores a copy of the
    column in sorted order.  A header entry is created for each block of rows
    (currently the block size is fixed at 4096).  These header entries are stored
    in a separate cacheable structure (a btree).  To search for data the header is
    used to determine which blocks need to be read from disk.

    For example, a btree index in a table with 1Bi rows requires
    sizeof(Scalar) * 256Ki bytes of memory and will generally need to read
    sizeof(Scalar) * 4096 bytes to find the correct row ids.

    This index is good for scalar columns with mostly distinct values and does best
    when the query is highly selective. It works with numeric, temporal, string,
    and binary columns.

    The btree index does not currently have any parameters though parameters such as
    the block size may be added in the future.
    """

    pass


@dataclass
class Bitmap:
    """Describe a Bitmap index configuration.

    A `Bitmap` index stores a bitmap for each distinct value in the column for
    every row.

    This index works best for low-cardinality numeric or string columns,
    where the number of unique values is small (i.e., less than a few thousands).
    `Bitmap` index can accelerate the following filters:

    - `<`, `<=`, `=`, `>`, `>=`
    - `IN (value1, value2, ...)`
    - `between (value1, value2)`
    - `is null`

    For example, a bitmap index with a table with 1Bi rows, and 128 distinct values,
    requires 128 / 8 * 1Bi bytes on disk.
    """

    pass


@dataclass
class LabelList:
    """Describe a LabelList index configuration.

    `LabelList` is a scalar index that can be used on `List<T>` columns to
    support queries with `array_has_all` and `array_has_any`
    using an underlying bitmap index.

    For example, it works with `tags`, `categories`, `keywords`, etc.
    """

    pass


@dataclass
class Fm:
    """Describe an FM-Index configuration.

    `Fm` is a scalar index on string or binary columns that accelerates
    substring search, i.e. `contains(col, 'needle')`. Unlike the tokenized
    `FTS` index, it matches arbitrary substrings of the raw bytes.

    For example, it works with `url`, `path`, `content`, etc.
    """

    pass


@dataclass
class NGram:
    """Describe an NGram index configuration.

    An `NGram` index is a scalar index on a UTF-8 string column that
    accelerates substring filters such as `contains(col, 'needle')`, along
    with some `LIKE` and regular-expression predicates. It tokenizes values
    into overlapping character n-grams (using Lance's default trigram
    parameters) and narrows a scan to the rows that share the query's n-grams;
    the exact predicate is then evaluated on those candidates, so the results
    are the same with or without the index.

    Unlike the `Fm` index, which matches arbitrary substrings of the raw
    bytes, `NGram` is trigram based, so a query shorter than the n-gram length
    cannot be served by the index.

    For example, it works with `text`, `description`, `comment`, etc.
    """

    pass


@dataclass
class ZoneMap:
    """Describe a ZoneMap index configuration.

    A `ZoneMap` index stores compact min and max summaries for contiguous
    ranges (zones) of rows. During a scan it skips any zone whose summary
    cannot satisfy the predicate, so it accelerates range and equality
    filters such as `col > 10`, `col BETWEEN a AND b`, and `col = x`,
    without changing the results.

    It suits large numeric or temporal columns whose values are correlated
    with row order (for example `timestamp`, `price`, `id`).
    """

    pass


@dataclass
class RTree:
    """Describe an RTree index configuration.

    `RTree` is a scalar index on a GeoArrow geometry column, that is, a column
    whose Arrow field metadata sets ``ARROW:extension:name`` to a GeoArrow type
    such as ``geoarrow.point``, ``geoarrow.polygon`` or ``geoarrow.wkb``. It
    stores the bounding box of each geometry and accelerates spatial filters
    passed to ``where()``.

    The index accelerates ``ST_Intersects``, ``ST_Contains``, ``ST_Within``,
    ``ST_Touches``, ``ST_Crosses``, ``ST_Overlaps``, ``ST_Covers`` and
    ``ST_CoveredBy`` between the indexed column and a constant geometry, in
    either argument order, for example
    ``ST_Within(geom, ST_GeomFromText('POLYGON ((...))'))``, as well as
    ``geom IS NULL``. These filters can be combined with other conditions
    using ``AND``.

    See the R-tree section of <https://docs.lancedb.com/indexing/scalar-index>
    for storing geometry, the other spatial functions, and spatial filters on
    vector search.

    Remote tables send the ``RTREE`` index type to the server, which must
    support it.

    Examples
    --------
    >>> config = RTree(page_size=1024)

    Attributes
    ----------
    page_size : int, optional
        The maximum number of entries in each R-tree page. Must be at least 2.
        ``None`` uses Lance's default of 4096.
    """

    page_size: Optional[int] = None

    def __post_init__(self) -> None:
        _reject_bool_fields(self, int_fields=("page_size",))


@dataclass
class ScalarPlugin:
    """Configure a scalar index of a type recognized by a registered database plugin.

    Use this for index types without a dedicated configuration class.
    Prefer a dedicated class, such as [BTree][lancedb.index.BTree], when one
    is available.

    An unknown plugin name or invalid parameters cause index creation to fail.

    Examples
    --------
    >>> from lancedb.index import ScalarPlugin
    >>> ScalarPlugin("bloomfilter", params={"number_of_items": 4096})
    ScalarPlugin(index_type='bloomfilter', params={'number_of_items': 4096})

    Pass it as ``config`` to ``create_index``:

    >>> table.create_index(  # doctest: +SKIP
    ...     "id",
    ...     config=ScalarPlugin("bloomfilter", '{"probability": 0.01}'),
    ... )

    Attributes
    ----------
    index_type: str
        The index type, case-insensitive. Surrounding whitespace is ignored.
        Must not be empty.
    params: dict or str, optional
        The index parameters, as a dict or as a string holding a JSON object.
        They are passed as given. Each plugin defines its parameters and
        defaults; refer to the plugin's documentation for guidance.

    Raises
    ------
    ValueError
        If ``index_type`` is empty, if ``params`` is a string that is not a
        JSON object, or if a dict ``params`` contains a non-finite number.
    TypeError
        If ``index_type`` is not a string, if ``params`` is not a dict, a
        string or None, or if a dict ``params`` has a non-string key or a
        value that is not JSON serializable.
    """

    index_type: str
    params: Optional[Union[Dict[str, Any], str]] = None

    def __post_init__(self):
        if not isinstance(self.index_type, str):
            raise TypeError(
                "ScalarPlugin index_type must be a str, got "
                + type(self.index_type).__name__
            )
        if not self.index_type.strip():
            raise ValueError("ScalarPlugin index_type must not be empty")
        if isinstance(self.params, str):
            try:
                # The standard json module accepts NaN and Infinity, which
                # are not JSON and would only fail in the native layer.
                parsed = json.loads(
                    self.params,
                    parse_constant=_reject_json_constant,
                )
            except json.JSONDecodeError as e:
                raise ValueError(f"ScalarPlugin params are not valid JSON: {e}") from e
            if not isinstance(parsed, dict):
                raise ValueError(
                    "ScalarPlugin params must be a JSON object, got "
                    + type(parsed).__name__
                )
        elif isinstance(self.params, dict):
            _validate_plugin_params(self.params)
        elif self.params is not None:
            raise TypeError(
                "ScalarPlugin params must be a dict, a JSON string or None, got "
                + type(self.params).__name__
            )

    @property
    def _params_json(self) -> Optional[str]:
        # Read by the native layer, which checks again that this is an object.
        if self.params is None or isinstance(self.params, str):
            return self.params
        return json.dumps(self.params, allow_nan=False)


def _reject_json_constant(constant: str):
    raise ValueError(
        f"ScalarPlugin params are not valid JSON: {constant} is not a JSON value"
    )


def _validate_plugin_params(params: Dict[str, Any]) -> None:
    """Check that dict plugin params encode as one JSON object.

    Without this, non-finite numbers encode as the invalid JSON tokens NaN
    and Infinity, non-string keys are silently converted to strings (so a
    dict holding both 1 and "1" encodes with duplicate keys), and values
    that are not JSON serializable only fail when the native layer reads
    the params.
    """
    try:
        json.dumps(params, allow_nan=False)
    except ValueError as e:
        raise ValueError(f"ScalarPlugin params are not valid JSON: {e}") from e
    except TypeError as e:
        raise TypeError(f"ScalarPlugin params must be JSON serializable: {e}") from e
    _validate_plugin_param_keys(params)


def _is_bool_like(value: Any) -> bool:
    if isinstance(value, bool):
        return True
    np = sys.modules.get("numpy")
    return np is not None and isinstance(value, np.bool_)


def _reject_bool_fields(
    instance: Any,
    *,
    int_fields: tuple[str, ...] = (),
    float_fields: tuple[str, ...] = (),
) -> None:
    for field_name in int_fields:
        if _is_bool_like(getattr(instance, field_name)):
            raise ValueError(f"{field_name} must be an integer, not bool")
    for field_name in float_fields:
        if _is_bool_like(getattr(instance, field_name)):
            raise ValueError(f"{field_name} must be a number, not bool")


def _validate_plugin_param_keys(value: Any) -> None:
    if isinstance(value, dict):
        for key, item in value.items():
            if not isinstance(key, str):
                raise TypeError(
                    "ScalarPlugin params keys must be strings, got "
                    + type(key).__name__
                )
            _validate_plugin_param_keys(item)
    elif isinstance(value, (list, tuple)):
        for item in value:
            _validate_plugin_param_keys(item)


@dataclass
class BloomFilter:
    """Describe a BloomFilter index configuration.

    A `BloomFilter` index is a scalar index that stores a compact probabilistic
    set-membership filter for each block of rows. It accelerates equality and
    `IN (...)` filters on high-cardinality columns by skipping blocks that
    provably cannot contain a queried value. A Bloom filter can report a false
    positive but never a false negative, so candidate blocks are still scanned
    and the results are identical with or without the index.

    Unlike `Bitmap`, which does best on low-cardinality columns, `BloomFilter`
    targets high-cardinality columns such as `id`, `uuid`, or `hash`.

    Parameters
    ----------
    number_of_items: Optional[int], default None
        The expected number of rows covered by each Bloom filter. Must be
        greater than zero. When unset, Lance's default is used.
    probability: Optional[float], default None
        The desired false-positive probability for each Bloom filter. Must be
        finite and strictly between 0 and 1; lower values use more space. When
        unset, Lance's default is used.
    """

    number_of_items: Optional[int] = None
    probability: Optional[float] = None

    def __post_init__(self) -> None:
        _reject_bool_fields(
            self,
            int_fields=("number_of_items",),
            float_fields=("probability",),
        )


@dataclass
class FTS:
    """Describe a FTS index configuration.

    `FTS` supports string columns, lists of strings, and JSON columns created
    from PyArrow ``pa.json_()``. JSON columns use Lance's JSON-aware tokenizer
    and are stored as ``LargeBinary`` with the ``lance.json`` logical type.
    Arbitrary binary columns are not supported.

    JSON queries use ``path,str,value`` triples. Paths are relative to the JSON
    column and use dots for nested object keys. For example,
    ``meta.tag,str,nature`` matches the string value at ``$.meta.tag``;
    it does not search other paths or JSON key names. The value is processed
    with the configured text tokenizer. Use ``str``, not ``string``.

    Create and query a JSON index through the modern API::

        import pyarrow as pa
        from lancedb.index import FTS

        table = db.create_table(
            "documents",
            pa.table({"doc": pa.array(
                ['{"meta":{"tag":"nature"}}'], type=pa.json_()
            )}),
        )
        table.create_index("doc", config=FTS())
        table.search(
            "meta.tag,str,nature", query_type="fts", fts_columns="doc"
        ).to_list()

    Create the index on the JSON column itself, not a JSON subpath such as
    ``doc.meta.tag``. JSON-path scalar indexes do not provide FTS path scoping.
    Plain text such as ``nature`` is not a valid JSON FTS query. The current
    Lance tokenizer can panic on malformed triples; see
    https://github.com/lance-format/lance/issues/8812.

    LanceDB Enterprise uses the same ``FTS()`` configuration and requires a
    server that supports JSON FTS. Wait for ``table.wait_for_index(["doc_idx"])``
    before searching a newly created index there with its default name.

    Examples
    --------
    Create an index configuration that uses 256-document posting blocks:

    >>> config = FTS(block_size=256)

    Create an index that treats each deepest-list element as one document:

    >>> from lancedb.query import DocumentGranularity
    >>> config = FTS(document_granularity=DocumentGranularity.LIST_ELEMENT)

    Create an index that splits code identifiers into searchable subwords:

    >>> config = FTS(analyzer="code", split_identifiers=True)

    Attributes
    ----------
    with_position : bool, default False
        Whether to store the position of the token in the document. Setting this
        to False can reduce the size of the index and improve indexing speed,
        but it will disable support for phrase queries.
    base_tokenizer : str, default "simple"
        The base tokenizer to use for tokenization. Options are:
        - "simple": Splits text by whitespace and punctuation.
        - "whitespace": Split text by whitespace, but not punctuation.
        - "raw": No tokenization. The entire text is treated as a single token.
        - "code": Tokenizes source code and identifiers.
        - "ngram": N-gram tokenizer for substring-style matching.
        - "icu": ICU dictionary-based word segmentation.
        - "icu/split": ICU segmentation with simple-style delimiter splitting.
        - "jieba/*": Jieba tokenizer loaded from Lance's language model home.
        - "lindera/*": Lindera tokenizer loaded from Lance's language model home.
    language : str, default "English"
        The language to use for stemming and stop-word removal. This is not the
        primary way to enable CJK tokenization.
    max_token_length : int, default 40
        The maximum token length to index. Tokens longer than this length will be
        ignored.
    lower_case : bool, default True
        Whether to convert the token to lower case. This makes queries case-insensitive.
    stem : bool, optional
        Whether to stem the token. Stemming reduces words to their root form.
        For example, in English "running" and "runs" would both be reduced to "run".
        ``None`` uses the base tokenizer's default: False for ``code`` and
        ``ngram``, True otherwise.
    remove_stop_words : bool, optional
        Whether to remove stop words. Stop words are common words that are often
        removed from text before indexing. For example, in English "the" and "and".
        ``None`` uses the base tokenizer's default: False for ``code`` and
        ``ngram``, True otherwise.
    custom_stop_words : list of str, optional
        Custom words replace the built-in language stop words
        and only take effect when ``remove_stop_words`` is True. ``None`` uses
        the built-in language list, while an empty list explicitly uses no
        stop words.
    ascii_folding : bool, default True
        Whether to fold ASCII characters. This converts accented characters to
        their ASCII equivalent. For example, "café" would be converted to "cafe".
    block_size : int, default 128
        The number of documents per compressed posting block. Supported values
        are 128 and 256. A value of 256 uses the experimental FTS V3 format
        and may introduce breaking changes.
    memory_limit : int, optional
        The total memory limit in MiB for the local FTS build stage. The limit
        is divided evenly among indexing workers. This build-only setting is
        not persisted with the index and does not apply to LanceDB Enterprise.
    num_workers : int, optional
        The number of workers for a local FTS build. By default Lance uses
        roughly half of the available CPU cores. The effective value is
        limited by the available compute capacity. This build-only setting is
        not persisted with the index and does not apply to LanceDB Enterprise.
    document_granularity : DocumentGranularity, default ROW
        ``ROW`` treats the selected text in one table row as one document.
        ``LIST_ELEMENT`` treats each element of the deepest list on the indexed
        field path as one document and returns its physical coordinates in
        ``_doc_index`` for matching queries.
    analyzer : {"text", "code"}, optional
        ``"code"`` selects the code analyzer. ``"text"`` selects a text-family
        analyzer with the selected ``base_tokenizer``; it does not reset an
        explicit compatible tokenizer to ``"simple"``. ``None`` infers the
        analyzer from ``base_tokenizer``. ``"code"`` cannot be combined with a
        ``base_tokenizer`` other than ``"simple"`` (the default) or ``"code"``.
        ``"text"`` cannot be combined with ``"code"``.
    split_identifiers : bool, optional
        Split code identifiers such as ``camelCase`` and ``snake_case`` into
        subwords. Setting this to True requires the code analyzer. The default
        is False, so ``analyzer="code"`` alone keeps identifiers whole.
    split_on_numerics : bool, optional
        Split identifier subwords at letter and number boundaries, for example
        ``utf8`` into ``utf`` and ``8``. The code analyzer default is True, but
        this only takes effect when ``split_identifiers=True``.
    preserve_original : bool, optional
        Also index the complete identifier next to its subwords. The code
        analyzer default is True, but this only takes effect when
        ``split_identifiers=True``.
    index_operators : bool, optional
        Index code operators such as ``::``, ``->`` and ``!=``. The code
        analyzer default is False.

    Notes
    -----
    LanceDB Embedded downloads the default dictionary for ``jieba/default``,
    ``lindera/ipadic``, ``lindera/ko-dic``, or ``lindera/unidic`` on first use
    and reuses it offline. Downloads are cached in the platform cache directory
    under ``lancedb/language-models``. To manage the files yourself, set
    ``LANCE_LANGUAGE_MODEL_HOME`` to a populated model directory. This disables
    downloads. Enterprise indexes use the dictionary installed on the server.
    """

    with_position: bool = False
    base_tokenizer: BaseTokenizerType = "simple"
    language: str = "English"
    max_token_length: Optional[int] = 40
    lower_case: bool = True
    stem: Optional[bool] = None
    remove_stop_words: Optional[bool] = None
    ascii_folding: bool = True
    ngram_min_length: int = 3
    ngram_max_length: int = 3
    prefix_only: bool = False
    block_size: int = 128
    custom_stop_words: Optional[List[str]] = None
    memory_limit: Optional[int] = None
    num_workers: Optional[int] = None
    document_granularity: DocumentGranularity = DocumentGranularity.ROW
    analyzer: Optional[Literal["text", "code"]] = None
    split_identifiers: Optional[bool] = None
    split_on_numerics: Optional[bool] = None
    preserve_original: Optional[bool] = None
    index_operators: Optional[bool] = None

    def __post_init__(self) -> None:
        _reject_bool_fields(
            self,
            int_fields=(
                "max_token_length",
                "ngram_min_length",
                "ngram_max_length",
                "block_size",
                "memory_limit",
                "num_workers",
            ),
        )


@dataclass
class HnswPq:
    """Describe an HNSW-PQ index configuration for Embedded tables.

    HNSW-PQ stands for Hierarchical Navigable Small World - Product Quantization.
    It is a variant of the HNSW algorithm that uses product quantization to compress
    the vectors. To create an HNSW-PQ index, you can specify the following parameters:

    Parameters
    ----------

    distance_type: str, default "l2"

        The distance metric used to train the index.

        The following distance types are available:

        "l2" - Euclidean distance. This is a very common distance metric that
        accounts for both magnitude and direction when determining the distance
        between vectors. l2 distance has a range of [0, ∞).

        "cosine" - Cosine distance.  Cosine distance is a distance metric
        calculated from the cosine similarity between two vectors. Cosine
        similarity is a measure of similarity between two non-zero vectors of an
        inner product space. It is defined to equal the cosine of the angle
        between them.  Unlike l2, the cosine distance is not affected by the
        magnitude of the vectors.  Cosine distance has a range of [0, 2].

        "dot" - Dot product. Dot distance is the dot product of two vectors. Dot
        distance has a range of (-∞, ∞). If the vectors are normalized (i.e. their
        l2 norm is 1), then dot distance is equivalent to the cosine distance.

    num_partitions: int, default sqrt(num_rows)

        The number of IVF partitions to create.

        For HNSW, we recommend a small number of partitions. Setting this to 1 works
        well for most tables. For very large tables, training just one HNSW graph
        will require too much memory. Each partition becomes its own HNSW graph, so
        setting this value higher reduces the peak memory use of training.

    num_sub_vectors: int, default is vector dimension / 16

        Number of sub-vectors of PQ.

        This value controls how much the vector is compressed during the
        quantization step. The more sub vectors there are the less the vector is
        compressed.  The default is the dimension of the vector divided by 16.
        If the dimension is not evenly divisible by 16 we use the dimension
        divided by 8.

        The above two cases are highly preferred.  Having 8 or 16 values per
        subvector allows us to use efficient SIMD instructions.

        If the dimension is not visible by 8 then we use 1 subvector.  This is not
        ideal and will likely result in poor performance.

    num_bits: int, default 8
        Number of bits to encode each sub-vector.

        This value controls how much the sub-vectors are compressed.  The more bits
        the more accurate the index but the slower search. Only 4 and 8 are supported.

    max_iterations: int, default 50

        Max iterations to train kmeans.

        When training an IVF index we use kmeans to calculate the partitions.  This
        parameter controls how many iterations of kmeans to run.

        Increasing this might improve the quality of the index but in most cases the
        parameter is unused because kmeans will converge with fewer iterations.  The
        parameter is only used in cases where kmeans does not appear to converge.  In
        those cases it is unlikely that setting this larger will lead to the index
        converging anyways.

    sample_rate: int, default 256

        The rate used to calculate the number of training vectors for kmeans.

        When an IVF index is trained, we need to calculate partitions.  These are
        groups of vectors that are similar to each other.  To do this we use an
        algorithm called kmeans.

        Running kmeans on a large dataset can be slow.  To speed this up we
        run kmeans on a random sample of the data.  This parameter controls the
        size of the sample.  The total number of vectors used to train the index
        is `sample_rate * num_partitions`.

        Increasing this value might improve the quality of the index but in
        most cases the default should be sufficient.

    m: int, default 20

        The number of neighbors to select for each vector in the HNSW graph.

        This value controls the tradeoff between search speed and accuracy.
        The higher the value the more accurate the search but the slower it will be.

    ef_construction: int, default 300

        The number of candidates to evaluate during the construction of the HNSW graph.

        This value controls the tradeoff between build speed and accuracy.
        The higher the value the more accurate the build but the slower it will be.
        150 to 300 is the typical range. 100 is a minimum for good quality search
        results. In most cases, there is no benefit to setting this higher than 500.
        This value should be set to a value that is not less than `ef` in the
        search phase.

    target_partition_size: int, default is 1,048,576

        The target size of each partition.

        This value controls the tradeoff between search performance and accuracy.
        faster search but less accurate results as higher value.
    """

    distance_type: Literal["l2", "cosine", "dot"] = "l2"
    num_partitions: Optional[int] = None
    num_sub_vectors: Optional[int] = None
    num_bits: int = 8
    max_iterations: int = 50
    sample_rate: int = 256
    m: int = 20
    ef_construction: int = 300
    target_partition_size: Optional[int] = None
    # Name of the accelerator (e.g. "cuda") to use for IVF training. When set,
    # create_index() dispatches to pylance to build the index on the accelerator.
    accelerator: Optional[str] = None

    def __post_init__(self) -> None:
        _reject_bool_fields(
            self,
            int_fields=(
                "num_partitions",
                "num_sub_vectors",
                "num_bits",
                "max_iterations",
                "sample_rate",
                "m",
                "ef_construction",
                "target_partition_size",
            ),
        )


@dataclass
class HnswSq:
    """Describe a HNSW-SQ index configuration.

    HNSW-SQ stands for Hierarchical Navigable Small World - Scalar Quantization.
    It is a variant of the HNSW algorithm that uses scalar quantization to compress
    the vectors.

    Parameters
    ----------

    distance_type: str, default "l2"

        The distance metric used to train the index.

        The following distance types are available:

        "l2" - Euclidean distance. This is a very common distance metric that
        accounts for both magnitude and direction when determining the distance
        between vectors. l2 distance has a range of [0, ∞).

        "cosine" - Cosine distance.  Cosine distance is a distance metric
        calculated from the cosine similarity between two vectors. Cosine
        similarity is a measure of similarity between two non-zero vectors of an
        inner product space. It is defined to equal the cosine of the angle
        between them.  Unlike l2, the cosine distance is not affected by the
        magnitude of the vectors.  Cosine distance has a range of [0, 2].

        "dot" - Dot product. Dot distance is the dot product of two vectors. Dot
        distance has a range of (-∞, ∞). If the vectors are normalized (i.e. their
        l2 norm is 1), then dot distance is equivalent to the cosine distance.

    num_partitions: int, default sqrt(num_rows)

        The number of IVF partitions to create.

        For HNSW, we recommend a small number of partitions. Setting this to 1 works
        well for most tables. For very large tables, training just one HNSW graph
        will require too much memory. Each partition becomes its own HNSW graph, so
        setting this value higher reduces the peak memory use of training.

    max_iterations: int, default 50

        Max iterations to train kmeans.

        When training an IVF index we use kmeans to calculate the partitions.
        This parameter controls how many iterations of kmeans to run.

        Increasing this might improve the quality of the index but in most cases
        the parameter is unused because kmeans will converge with fewer iterations.
        The parameter is only used in cases where kmeans does not appear to converge.
        In those cases it is unlikely that setting this larger will lead to
        the index converging anyways.

    sample_rate: int, default 256

        The rate used to calculate the number of training vectors for kmeans.

        When an IVF index is trained, we need to calculate partitions.  These
        are groups of vectors that are similar to each other.  To do this
        we use an algorithm called kmeans.

        Running kmeans on a large dataset can be slow.  To speed this up we
        run kmeans on a random sample of the data.  This parameter controls the
        size of the sample.  The total number of vectors used to train the index
        is `sample_rate * num_partitions`.

        Increasing this value might improve the quality of the index but in
        most cases the default should be sufficient.

    m: int, default 20

        The number of neighbors to select for each vector in the HNSW graph.

        This value controls the tradeoff between search speed and accuracy.
        The higher the value the more accurate the search but the slower it will be.

    ef_construction: int, default 300

        The number of candidates to evaluate during the construction of the HNSW graph.

        This value controls the tradeoff between build speed and accuracy.
        The higher the value the more accurate the build but the slower it will be.
        150 to 300 is the typical range. 100 is a minimum for good quality search
        results. In most cases, there is no benefit to setting this higher than 500.
        This value should be set to a value that is not less than `ef` in the search
        phase.

    target_partition_size: int, default is 1,048,576

        The target size of each partition.

        This value controls the tradeoff between search performance and accuracy.
        faster search but less accurate results as higher value.
    """

    distance_type: Literal["l2", "cosine", "dot"] = "l2"
    num_partitions: Optional[int] = None
    max_iterations: int = 50
    sample_rate: int = 256
    m: int = 20
    ef_construction: int = 300
    target_partition_size: Optional[int] = None
    # Name of the accelerator (e.g. "cuda") to use for IVF training. When set,
    # create_index() dispatches to pylance to build the index on the accelerator.
    accelerator: Optional[str] = None

    def __post_init__(self) -> None:
        _reject_bool_fields(
            self,
            int_fields=(
                "num_partitions",
                "max_iterations",
                "sample_rate",
                "m",
                "ef_construction",
                "target_partition_size",
            ),
        )


@dataclass
class HnswFlat:
    """Describe an HNSW-FLAT index configuration for Embedded tables.

    On Enterprise tables, use ``IvfFlat()`` to keep unquantized vectors
    without a graph or ``HnswSq()`` to keep HNSW with scalar quantization.

    HNSW-FLAT stands for Hierarchical Navigable Small World without quantization.
    It stores raw vectors in the HNSW graph, providing the highest recall among
    the IVF_HNSW family at the cost of more memory and disk space compared to
    :class:`HnswSq` or :class:`HnswPq`.

    Parameters
    ----------

    distance_type: str, default "l2"

        The distance metric used to train the index.

        The following distance types are available:

        "l2" - Euclidean distance. This is a very common distance metric that
        accounts for both magnitude and direction when determining the distance
        between vectors. l2 distance has a range of [0, ∞).

        "cosine" - Cosine distance.  Cosine distance is a distance metric
        calculated from the cosine similarity between two vectors. Cosine
        similarity is a measure of similarity between two non-zero vectors of an
        inner product space. It is defined to equal the cosine of the angle
        between them.  Unlike l2, the cosine distance is not affected by the
        magnitude of the vectors.  Cosine distance has a range of [0, 2].

        "dot" - Dot product. Dot distance is the dot product of two vectors. Dot
        distance has a range of (-∞, ∞). If the vectors are normalized (i.e. their
        l2 norm is 1), then dot distance is equivalent to the cosine distance.

    num_partitions: int, default sqrt(num_rows)

        The number of IVF partitions to create.

        For HNSW, we recommend a small number of partitions. Setting this to 1
        works well for most tables. For very large tables, training just one HNSW
        graph will require too much memory. Each partition becomes its own HNSW
        graph, so setting this value higher reduces the peak memory use of
        training.

    max_iterations: int, default 50

        Max iterations to train kmeans.

        When training an IVF index we use kmeans to calculate the partitions.
        This parameter controls how many iterations of kmeans to run.

    sample_rate: int, default 256

        The rate used to calculate the number of training vectors for kmeans.

    m: int, default 20

        The number of neighbors to select for each vector in the HNSW graph.

        This value controls the tradeoff between search speed and accuracy.
        The higher the value the more accurate the search but the slower it
        will be.

    ef_construction: int, default 300

        The number of candidates to evaluate during the construction of the HNSW
        graph.

        This value controls the tradeoff between build speed and accuracy.
        The higher the value the more accurate the build but the slower it will
        be.  150 to 300 is the typical range. 100 is a minimum for good quality
        search results. In most cases, there is no benefit to setting this higher
        than 500.  This value should be set to a value that is not less than `ef`
        in the search phase.

    target_partition_size: int, default is 1,048,576

        The target size of each partition.
    """

    distance_type: Literal["l2", "cosine", "dot"] = "l2"
    num_partitions: Optional[int] = None
    max_iterations: int = 50
    sample_rate: int = 256
    m: int = 20
    ef_construction: int = 300
    target_partition_size: Optional[int] = None

    def __post_init__(self) -> None:
        _reject_bool_fields(
            self,
            int_fields=(
                "num_partitions",
                "max_iterations",
                "sample_rate",
                "m",
                "ef_construction",
                "target_partition_size",
            ),
        )


# Backwards-compatible aliases
IvfHnswPq = HnswPq
IvfHnswSq = HnswSq
IvfHnswFlat = HnswFlat


@dataclass
class IvfFlat:
    """Describes an IVF Flat Index

    This index stores raw vectors.
    These vectors are grouped into partitions of similar vectors.
    Each partition keeps track of a centroid which is
    the average value of all vectors in the group.

    Attributes
    ----------
    distance_type: str, default "l2"
        The distance metric used to train the index

        This is used when training the index to calculate the IVF partitions
        (vectors are grouped in partitions with similar vectors according to this
        distance type).

        The index can serve searches that use this metric. See
        [LanceVectorQueryBuilder.distance_type][lancedb.query.LanceVectorQueryBuilder.distance_type]
        for index selection and fallback.

        The following distance types are available:

        "l2" - Euclidean distance. This is a very common distance metric that
        accounts for both magnitude and direction when determining the distance
        between vectors. l2 distance has a range of [0, ∞).

        "cosine" - Cosine distance.  Cosine distance is a distance metric
        calculated from the cosine similarity between two vectors. Cosine
        similarity is a measure of similarity between two non-zero vectors of an
        inner product space. It is defined to equal the cosine of the angle
        between them.  Unlike l2, the cosine distance is not affected by the
        magnitude of the vectors.  Cosine distance has a range of [0, 2].

        Note: the cosine distance is undefined when one (or both) of the vectors
        are all zeros (there is no direction).  These vectors are invalid and may
        never be returned from a vector search.

        "dot" - Dot product. Dot distance is the dot product of two vectors. Dot
        distance has a range of (-∞, ∞). If the vectors are normalized (i.e. their
        l2 norm is 1), then dot distance is equivalent to the cosine distance.

        "hamming" - Hamming distance. Hamming distance is a distance metric
        calculated as the number of positions at which the corresponding bits are
        different. Hamming distance has a range of [0, vector dimension].

    num_partitions: int, default sqrt(num_rows)
        The number of IVF partitions to create.

        This value should generally scale with the number of rows in the dataset.
        By default the number of partitions is the square root of the number of
        rows.

        If this value is too large then the first part of the search (picking the
        right partition) will be slow.  If this value is too small then the second
        part of the search (searching within a partition) will be slow.

    max_iterations: int, default 50
        Max iteration to train kmeans.

        When training an IVF PQ index we use kmeans to calculate the partitions.
        This parameter controls how many iterations of kmeans to run.

        Increasing this might improve the quality of the index but in most cases
        these extra iterations have diminishing returns.

        The default value is 50.
    sample_rate: int, default 256
        The rate used to calculate the number of training vectors for kmeans.

        When an IVF PQ index is trained, we need to calculate partitions.  These
        are groups of vectors that are similar to each other.  To do this we use an
        algorithm called kmeans.

        Running kmeans on a large dataset can be slow.  To speed this up we run
        kmeans on a random sample of the data.  This parameter controls the size of
        the sample.  The total number of vectors used to train the index is
        `sample_rate * num_partitions`.

        Increasing this value might improve the quality of the index but in most
        cases the default should be sufficient.

        The default value is 256.

    target_partition_size: int, default is 8192

        The target size of each partition.

        This value controls the tradeoff between search performance and accuracy.
        faster search but less accurate results as higher value.
    """

    distance_type: Literal["l2", "cosine", "dot", "hamming"] = "l2"
    num_partitions: Optional[int] = None
    max_iterations: int = 50
    sample_rate: int = 256
    target_partition_size: Optional[int] = None
    # Name of the accelerator (e.g. "cuda") to use for IVF training. When set,
    # create_index() dispatches to pylance to build the index on the accelerator.
    accelerator: Optional[str] = None

    def __post_init__(self) -> None:
        _reject_bool_fields(
            self,
            int_fields=(
                "num_partitions",
                "max_iterations",
                "sample_rate",
                "target_partition_size",
            ),
        )


@dataclass
class IvfSq:
    """Describes an IVF Scalar Quantization (SQ) index.

    Enterprise requires server support for IVF_SQ. Older servers may reject it.

    This index applies scalar quantization to compress vectors and organizes the
    quantized vectors into IVF partitions. It offers a balance between search
    speed and storage efficiency while keeping good recall.

    Attributes
    ----------
    distance_type: str, default "l2"
        The distance metric used to train and search the index. Supported values
        are "l2", "cosine", and "dot".
    num_partitions: int, default sqrt(num_rows)
        Number of IVF partitions to create.
    max_iterations: int, default 50
        Maximum iterations for kmeans during partition training.
    sample_rate: int, default 256
        Controls the number of training vectors: sample_rate * num_partitions.
    target_partition_size: int, optional
        Target size for each partition; adjusts the balance between speed and accuracy.
    """

    distance_type: Literal["l2", "cosine", "dot"] = "l2"
    num_partitions: Optional[int] = None
    max_iterations: int = 50
    sample_rate: int = 256
    target_partition_size: Optional[int] = None
    # Name of the accelerator (e.g. "cuda") to use for IVF training. When set,
    # create_index() dispatches to pylance to build the index on the accelerator.
    accelerator: Optional[str] = None

    def __post_init__(self) -> None:
        _reject_bool_fields(
            self,
            int_fields=(
                "num_partitions",
                "max_iterations",
                "sample_rate",
                "target_partition_size",
            ),
        )


@dataclass
class IvfPq:
    """Describes an IVF PQ Index

    This index stores a compressed (quantized) copy of every vector.  These vectors
    are grouped into partitions of similar vectors.  Each partition keeps track of
    a centroid which is the average value of all vectors in the group.

    During a query the centroids are compared with the query vector to find the
    closest partitions.  The compressed vectors in these partitions are then
    searched to find the closest vectors.

    The compression scheme is called product quantization.  Each vector is divide
    into subvectors and then each subvector is quantized into a small number of
    bits.  the parameters `num_bits` and `num_subvectors` control this process,
    providing a tradeoff between index size (and thus search speed) and index
    accuracy.

    The partitioning process is called IVF and the `num_partitions` parameter
    controls how many groups to create.

    Note that training an IVF PQ index on a large dataset is a slow operation and
    currently is also a memory intensive operation.

    Attributes
    ----------
    distance_type: str, default "l2"
        The distance metric used to train the index

        This is used when training the index to calculate the IVF partitions
        (vectors are grouped in partitions with similar vectors according to this
        distance type) and to calculate a subvector's code during quantization.

        The index can serve searches that use this metric. See
        [LanceVectorQueryBuilder.distance_type][lancedb.query.LanceVectorQueryBuilder.distance_type]
        for index selection and fallback.

        The following distance types are available:

        "l2" - Euclidean distance. This is a very common distance metric that
        accounts for both magnitude and direction when determining the distance
        between vectors. l2 distance has a range of [0, ∞).

        "cosine" - Cosine distance.  Cosine distance is a distance metric
        calculated from the cosine similarity between two vectors. Cosine
        similarity is a measure of similarity between two non-zero vectors of an
        inner product space. It is defined to equal the cosine of the angle
        between them.  Unlike l2, the cosine distance is not affected by the
        magnitude of the vectors.  Cosine distance has a range of [0, 2].

        Note: the cosine distance is undefined when one (or both) of the vectors
        are all zeros (there is no direction).  These vectors are invalid and may
        never be returned from a vector search.

        "dot" - Dot product. Dot distance is the dot product of two vectors. Dot
        distance has a range of (-∞, ∞). If the vectors are normalized (i.e. their
        l2 norm is 1), then dot distance is equivalent to the cosine distance.
    num_partitions: int, default sqrt(num_rows)
        The number of IVF partitions to create.

        This value should generally scale with the number of rows in the dataset.
        By default the number of partitions is the square root of the number of
        rows.

        If this value is too large then the first part of the search (picking the
        right partition) will be slow.  If this value is too small then the second
        part of the search (searching within a partition) will be slow.
    num_sub_vectors: int, default is vector dimension / 16
        Number of sub-vectors of PQ.

        This value controls how much the vector is compressed during the
        quantization step.  The more sub vectors there are the less the vector is
        compressed.  The default is the dimension of the vector divided by 16.  If
        the dimension is not evenly divisible by 16 we use the dimension divided by
        8.

        The above two cases are highly preferred.  Having 8 or 16 values per
        subvector allows us to use efficient SIMD instructions.

        If the dimension is not visible by 8 then we use 1 subvector.  This is not
        ideal and will likely result in poor performance.
    num_bits: int, default 8
        Number of bits to encode each sub-vector.

        This value controls how much the sub-vectors are compressed.  The more bits
        the more accurate the index but the slower search.  The default is 8
        bits.  Only 4 and 8 are supported.
    max_iterations: int, default 50
        Max iteration to train kmeans.

        When training an IVF PQ index we use kmeans to calculate the partitions.
        This parameter controls how many iterations of kmeans to run.

        Increasing this might improve the quality of the index but in most cases
        these extra iterations have diminishing returns.

        The default value is 50.
    sample_rate: int, default 256
        The rate used to calculate the number of training vectors for kmeans.

        When an IVF PQ index is trained, we need to calculate partitions.  These
        are groups of vectors that are similar to each other.  To do this we use an
        algorithm called kmeans.

        Running kmeans on a large dataset can be slow.  To speed this up we run
        kmeans on a random sample of the data.  This parameter controls the size of
        the sample.  The total number of vectors used to train the index is
        `sample_rate * num_partitions`.

        Increasing this value might improve the quality of the index but in most
        cases the default should be sufficient.

        The default value is 256.

    target_partition_size: int, default is 8192

        The target size of each partition.

        This value controls the tradeoff between search performance and accuracy.
        faster search but less accurate results as higher value.
    """

    distance_type: Literal["l2", "cosine", "dot"] = "l2"
    num_partitions: Optional[int] = None
    num_sub_vectors: Optional[int] = None
    num_bits: int = 8
    max_iterations: int = 50
    sample_rate: int = 256
    target_partition_size: Optional[int] = None
    # Name of the accelerator (e.g. "cuda") to use for IVF training. When set,
    # create_index() dispatches to pylance to build the index on the accelerator.
    accelerator: Optional[str] = None

    def __post_init__(self) -> None:
        _reject_bool_fields(
            self,
            int_fields=(
                "num_partitions",
                "num_sub_vectors",
                "num_bits",
                "max_iterations",
                "sample_rate",
                "target_partition_size",
            ),
        )


@dataclass
class IvfRq:
    """Describes an IVF RQ Index

    IVF-RQ (RabitQ Quantization) compresses vectors using RabitQ quantization
    and organizes them into IVF partitions.

    The compression scheme is called RabitQ quantization. Each dimension is
    quantized into a small number of bits. The parameters `num_bits` and
    `num_partitions` control this process, providing a tradeoff between
    index size (and thus search speed) and index accuracy.

    The partitioning process is called IVF and the `num_partitions` parameter
    controls how many groups to create.

    Note that training an IVF RQ index on a large dataset is a slow operation
    and currently is also a memory intensive operation.

    Attributes
    ----------
    distance_type: str, default "l2"
        Distance metric used to train the index and for quantization.

        The following distance types are available:

        "l2" - Euclidean distance.
        "cosine" - Cosine distance.
        "dot" - Dot product.

    num_partitions: int, default sqrt(num_rows)
        Number of IVF partitions to create.

    num_bits: int, optional
        Number of bits to encode each dimension in the RabitQ codebook.
        If None, uses Lance's default (currently 5), matching Rust and Node.
        Set to 1 to retain the previous Python default and maximum compression.
        Five-bit vector codes use roughly five times the storage of one-bit codes,
        in addition to other index overhead.

    max_iterations: int, default 50
        Max iterations to train kmeans when computing IVF partitions.

    sample_rate: int, default 256
        Controls the number of training vectors: sample_rate * num_partitions.

    target_partition_size: int, default is 8192
        Target size of each partition.
    """

    distance_type: Literal["l2", "cosine", "dot"] = "l2"
    num_partitions: Optional[int] = None
    num_bits: Optional[int] = None
    max_iterations: int = 50
    sample_rate: int = 256
    target_partition_size: Optional[int] = None
    # Name of the accelerator (e.g. "cuda") to use for IVF training. When set,
    # create_index() dispatches to pylance to build the index on the accelerator.
    accelerator: Optional[str] = None

    def __post_init__(self) -> None:
        _reject_bool_fields(
            self,
            int_fields=(
                "num_partitions",
                "num_bits",
                "max_iterations",
                "sample_rate",
                "target_partition_size",
            ),
        )


# The API reference renders this module with a single mkdocstrings directive,
# which only picks up names listed here. New public names must be added to this
# list, or they will silently go undocumented.
__all__ = [
    "BTree",
    "IvfPq",
    "IvfHnswPq",
    "IvfHnswSq",
    "IvfHnswFlat",
    "IvfSq",
    "IvfRq",
    "IvfFlat",
    "HnswPq",
    "HnswSq",
    "HnswFlat",
    "IndexConfig",
    "FTS",
    "Bitmap",
    "LabelList",
    "Fm",
    "NGram",
    "ZoneMap",
    "RTree",
    "ScalarPlugin",
    "BloomFilter",
]
