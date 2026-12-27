// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import { materializeLanceError } from "./errors";
import { validateU32Integer } from "./materialized_view";
import { Index as LanceDbIndex } from "./native";

/**
 * Options to create an `IVF_PQ` index
 */
export interface IvfPqOptions {
  /**
   * The number of IVF partitions to create.
   *
   * This value should generally scale with the number of rows in the dataset.
   * When set, this takes precedence over `targetPartitionSize`. When omitted,
   * the partition count is derived from `targetPartitionSize`, which defaults
   * to 8192 rows for this index type.
   *
   * If this value is too large then the first part of the search (picking the
   * right partition) will be slow.  If this value is too small then the second
   * part of the search (searching within a partition) will be slow.
   */
  numPartitions?: number;

  /**
   * The target number of rows in each IVF partition.
   *
   * This is an alternative to `numPartitions`. When it is set and
   * `numPartitions` is not, the number of partitions is derived by dividing
   * the number of rows by this value. When both are set, `numPartitions` is
   * used and this value is ignored. When neither is set, the target is
   * 8192 rows.
   *
   * Larger partitions mean fewer of them, which makes the first part of the
   * search (picking the right partitions) faster and the second part
   * (searching within a partition) slower.
   */
  targetPartitionSize?: number;

  /**
   * Number of sub-vectors of PQ.
   *
   * This value controls how much the vector is compressed during the quantization step.
   * The more sub vectors there are the less the vector is compressed.  The default is
   * the dimension of the vector divided by 16.  If the dimension is not evenly divisible
   * by 16 we use the dimension divided by 8.
   *
   * The above two cases are highly preferred.  Having 8 or 16 values per subvector allows
   * us to use efficient SIMD instructions.
   *
   * If the dimension is not visible by 8 then we use 1 subvector.  This is not ideal and
   * will likely result in poor performance.
   */
  numSubVectors?: number;

  /**
   * Number of bits per sub-vector.
   *
   * This value controls how much each subvector is compressed.  The more bits the more
   * accurate the index will be but the slower search.  The default is 8 bits.
   *
   * The number of bits must be 4 or 8.
   */
  numBits?: number;

  /**
   * Distance type to use to build the index.
   *
   * Default value is "l2".
   *
   * This is used when training the index to calculate the IVF partitions
   * (vectors are grouped in partitions with similar vectors according to this
   * distance type) and to calculate a subvector's code during quantization.
   *
   * The index can serve searches that use this metric. See
   * {@link VectorQuery.distanceType} for index selection and fallback.
   *
   * The following distance types are available:
   *
   * "l2" - Euclidean distance. This is a very common distance metric that
   * accounts for both magnitude and direction when determining the distance
   * between vectors. l2 distance has a range of [0, ∞).
   *
   * "cosine" - Cosine distance.  Cosine distance is a distance metric
   * calculated from the cosine similarity between two vectors. Cosine
   * similarity is a measure of similarity between two non-zero vectors of an
   * inner product space. It is defined to equal the cosine of the angle
   * between them.  Unlike l2, the cosine distance is not affected by the
   * magnitude of the vectors.  Cosine distance has a range of [0, 2].
   *
   * Note: the cosine distance is undefined when one (or both) of the vectors
   * are all zeros (there is no direction).  These vectors are invalid and may
   * never be returned from a vector search.
   *
   * "dot" - Dot product. Dot distance is the dot product of two vectors. Dot
   * distance has a range of (-∞, ∞). If the vectors are normalized (i.e. their
   * l2 norm is 1), then dot distance is equivalent to the cosine distance.
   */
  distanceType?: "l2" | "cosine" | "dot";

  /**
   * Max iteration to train IVF kmeans.
   *
   * When training an IVF PQ index we use kmeans to calculate the partitions.  This parameter
   * controls how many iterations of kmeans to run.
   *
   * Increasing this might improve the quality of the index but in most cases these extra
   * iterations have diminishing returns.
   *
   * The default value is 50.
   */
  maxIterations?: number;

  /**
   * The number of vectors, per partition, to sample when training IVF kmeans.
   *
   * When an IVF PQ index is trained, we need to calculate partitions.  These are groups
   * of vectors that are similar to each other.  To do this we use an algorithm called kmeans.
   *
   * Running kmeans on a large dataset can be slow.  To speed this up we run kmeans on a
   * random sample of the data.  This parameter controls the size of the sample.  The total
   * number of vectors used to train the index is `sample_rate * num_partitions`.
   *
   * Increasing this value might improve the quality of the index but in most cases the
   * default should be sufficient.
   *
   * The default value is 256.
   */
  sampleRate?: number;
}

export interface IvfRqOptions {
  /**
   * The number of IVF partitions to create.
   *
   * This value should generally scale with the number of rows in the dataset.
   * When set, this takes precedence over `targetPartitionSize`. When omitted,
   * the partition count is derived from `targetPartitionSize`, which defaults
   * to 4096 rows for this index type.
   *
   * If this value is too large then the first part of the search (picking the
   * right partition) will be slow. If this value is too small then the second
   * part of the search (searching within a partition) will be slow.
   */
  numPartitions?: number;

  /**
   * The target number of rows in each IVF partition.
   *
   * This is an alternative to `numPartitions`. When it is set and
   * `numPartitions` is not, the number of partitions is derived by dividing
   * the number of rows by this value. When both are set, `numPartitions` is
   * used and this value is ignored. When neither is set, the target is
   * 4096 rows.
   *
   * Larger partitions mean fewer of them, which makes the first part of the
   * search (picking the right partitions) faster and the second part
   * (searching within a partition) slower.
   */
  targetPartitionSize?: number;

  /**
   * Number of bits per dimension for residual quantization.
   *
   * This value controls how much each residual component is compressed. The more
   * bits, the more accurate the index will be but the slower search. Typical values
   * are small integers. If unset, uses Lance's default (currently 5 bits per
   * dimension). Set to 1 for maximum compression.
   */
  numBits?: number;

  /**
   * Distance type to use to build the index.
   *
   * Default value is "l2".
   *
   * This is used when training the index to calculate the IVF partitions
   * (vectors are grouped in partitions with similar vectors according to this
   * distance type) and during quantization.
   *
   * The index can serve searches that use this metric. See
   * {@link VectorQuery.distanceType} for index selection and fallback.
   *
   * The following distance types are available:
   *
   * "l2" - Euclidean distance.
   * "cosine" - Cosine distance.
   * "dot" - Dot product.
   */
  distanceType?: "l2" | "cosine" | "dot";

  /**
   * Max iterations to train IVF kmeans.
   *
   * When training an IVF index we use kmeans to calculate the partitions. This parameter
   * controls how many iterations of kmeans to run.
   *
   * The default value is 50.
   */
  maxIterations?: number;

  /**
   * The number of vectors, per partition, to sample when training IVF kmeans.
   *
   * When an IVF index is trained, we need to calculate partitions. These are groups
   * of vectors that are similar to each other. To do this we use an algorithm called kmeans.
   *
   * Running kmeans on a large dataset can be slow. To speed this up we run kmeans on a
   * random sample of the data. This parameter controls the size of the sample. The total
   * number of vectors used to train the index is `sample_rate * num_partitions`.
   *
   * Increasing this value might improve the quality of the index but in most cases the
   * default should be sufficient.
   *
   * The default value is 256.
   */
  sampleRate?: number;
}

export interface IvfSqOptions {
  /**
   * The number of IVF partitions to create.
   *
   * This value should generally scale with the number of rows in the dataset.
   * When set, this takes precedence over `targetPartitionSize`. When omitted,
   * the partition count is derived from `targetPartitionSize`.
   *
   * If this value is too large then the first part of the search (picking the
   * right partition) will be slow. If this value is too small then the second
   * part of the search (searching within a partition) will be slow.
   */
  numPartitions?: number;

  /**
   * The target number of rows in each IVF partition.
   *
   * This is an alternative to `numPartitions`. When it is set and
   * `numPartitions` is not, the number of partitions is derived by dividing
   * the number of rows by this value. When both are set, `numPartitions` is
   * used and this value is ignored.
   *
   * Larger partitions mean fewer of them, which makes the first part of the
   * search (picking the right partitions) faster and the second part
   * (searching within a partition) slower.
   */
  targetPartitionSize?: number;

  /**
   * Distance type to use to build the index.
   *
   * Default value is "l2".
   *
   * This is used when training the index to calculate the IVF partitions
   * (vectors are grouped in partitions with similar vectors according to this
   * distance type) and during quantization.
   *
   * The index can serve searches that use this metric. See
   * {@link VectorQuery.distanceType} for index selection and fallback.
   *
   * The following distance types are available:
   *
   * "l2" - Euclidean distance.
   * "cosine" - Cosine distance.
   * "dot" - Dot product.
   */
  distanceType?: "l2" | "cosine" | "dot";

  /**
   * Max iterations to train IVF kmeans.
   *
   * When training an IVF index we use kmeans to calculate the partitions. This
   * parameter controls how many iterations of kmeans to run.
   *
   * The default value is 50.
   */
  maxIterations?: number;

  /**
   * The number of vectors, per partition, to sample when training IVF kmeans.
   *
   * When an IVF index is trained, we need to calculate partitions. These are
   * groups of vectors that are similar to each other. To do this we use an
   * algorithm called kmeans.
   *
   * Running kmeans on a large dataset can be slow. To speed this up we run
   * kmeans on a random sample of the data. This parameter controls the size of
   * the sample. The total number of vectors used to train the index is
   * `sample_rate * num_partitions`.
   *
   * Increasing this value might improve the quality of the index but in most
   * cases the default should be sufficient.
   *
   * The default value is 256.
   */
  sampleRate?: number;
}

/**
 * Options to create an `HNSW_PQ` index
 */
export interface HnswPqOptions {
  /**
   * The distance metric used to train the index.
   *
   * Default value is "l2".
   *
   * The following distance types are available:
   *
   * "l2" - Euclidean distance. This is a very common distance metric that
   * accounts for both magnitude and direction when determining the distance
   * between vectors. l2 distance has a range of [0, ∞).
   *
   * "cosine" - Cosine distance.  Cosine distance is a distance metric
   * calculated from the cosine similarity between two vectors. Cosine
   * similarity is a measure of similarity between two non-zero vectors of an
   * inner product space. It is defined to equal the cosine of the angle
   * between them.  Unlike l2, the cosine distance is not affected by the
   * magnitude of the vectors.  Cosine distance has a range of [0, 2].
   *
   * "dot" - Dot product. Dot distance is the dot product of two vectors. Dot
   * distance has a range of (-∞, ∞). If the vectors are normalized (i.e. their
   * l2 norm is 1), then dot distance is equivalent to the cosine distance.
   */
  distanceType?: "l2" | "cosine" | "dot";

  /**
   * The number of IVF partitions to create.
   *
   * When set, this takes precedence over `targetPartitionSize`.
   *
   * For HNSW, we recommend a small number of partitions. Setting this to 1 works
   * well for most tables. For very large tables, training just one HNSW graph
   * will require too much memory. Each partition becomes its own HNSW graph, so
   * setting this value higher reduces the peak memory use of training.
   *
   */
  numPartitions?: number;

  /**
   * The target number of rows in each IVF partition.
   *
   * This is an alternative to `numPartitions`. When it is set and
   * `numPartitions` is not, the number of partitions is derived by dividing
   * the number of rows by this value. When both are set, `numPartitions` is
   * used and this value is ignored. When neither is set, the target is
   * 1,048,576 rows.
   *
   * Larger partitions mean fewer of them, which makes the first part of the
   * search (picking the right partitions) faster and the second part
   * (searching within a partition) slower.
   */
  targetPartitionSize?: number;

  /**
   * Number of sub-vectors of PQ.
   *
   * This value controls how much the vector is compressed during the quantization step.
   * The more sub vectors there are the less the vector is compressed.  The default is
   * the dimension of the vector divided by 16.  If the dimension is not evenly divisible
   * by 16 we use the dimension divided by 8.
   *
   * The above two cases are highly preferred.  Having 8 or 16 values per subvector allows
   * us to use efficient SIMD instructions.
   *
   * If the dimension is not visible by 8 then we use 1 subvector.  This is not ideal and
   * will likely result in poor performance.
   *
   */
  numSubVectors?: number;

  /**
   * Number of bits per sub-vector.
   *
   * This value controls how much each subvector is compressed.  The more bits the more
   * accurate the index will be but the slower search.  The default is 8 bits.
   *
   * The number of bits must be 4 or 8.
   */
  numBits?: number;

  /**
   * Max iterations to train kmeans.
   *
   * The default value is 50.
   *
   * When training an IVF index we use kmeans to calculate the partitions.  This parameter
   * controls how many iterations of kmeans to run.
   *
   * Increasing this might improve the quality of the index but in most cases the parameter
   * is unused because kmeans will converge with fewer iterations.  The parameter is only
   * used in cases where kmeans does not appear to converge.  In those cases it is unlikely
   * that setting this larger will lead to the index converging anyways.
   *
   */
  maxIterations?: number;

  /**
   * The rate used to calculate the number of training vectors for kmeans.
   *
   * Default value is 256.
   *
   * When an IVF index is trained, we need to calculate partitions.  These are groups
   * of vectors that are similar to each other.  To do this we use an algorithm called kmeans.
   *
   * Running kmeans on a large dataset can be slow.  To speed this up we run kmeans on a
   * random sample of the data.  This parameter controls the size of the sample.  The total
   * number of vectors used to train the index is `sample_rate * num_partitions`.
   *
   * Increasing this value might improve the quality of the index but in most cases the
   * default should be sufficient.
   *
   */
  sampleRate?: number;

  /**
   * The number of neighbors to select for each vector in the HNSW graph.
   *
   * The default value is 20.
   *
   * This value controls the tradeoff between search speed and accuracy.
   * The higher the value the more accurate the search but the slower it will be.
   *
   */
  m?: number;

  /**
   * The number of candidates to evaluate during the construction of the HNSW graph.
   *
   * The default value is 300.
   *
   * This value controls the tradeoff between build speed and accuracy.
   * The higher the value the more accurate the build but the slower it will be.
   * 150 to 300 is the typical range. 100 is a minimum for good quality search
   * results. In most cases, there is no benefit to setting this higher than 500.
   * This value should be set to a value that is not less than `ef` in the search phase.
   *
   */
  efConstruction?: number;
}

/**
 * Options to create an `HNSW_SQ` index
 */
export interface HnswSqOptions {
  /**
   * The distance metric used to train the index.
   *
   * Default value is "l2".
   *
   * The following distance types are available:
   *
   * "l2" - Euclidean distance. This is a very common distance metric that
   * accounts for both magnitude and direction when determining the distance
   * between vectors. l2 distance has a range of [0, ∞).
   *
   * "cosine" - Cosine distance.  Cosine distance is a distance metric
   * calculated from the cosine similarity between two vectors. Cosine
   * similarity is a measure of similarity between two non-zero vectors of an
   * inner product space. It is defined to equal the cosine of the angle
   * between them.  Unlike l2, the cosine distance is not affected by the
   * magnitude of the vectors.  Cosine distance has a range of [0, 2].
   *
   * "dot" - Dot product. Dot distance is the dot product of two vectors. Dot
   * distance has a range of (-∞, ∞). If the vectors are normalized (i.e. their
   * l2 norm is 1), then dot distance is equivalent to the cosine distance.
   */
  distanceType?: "l2" | "cosine" | "dot";

  /**
   * The number of IVF partitions to create.
   *
   * When set, this takes precedence over `targetPartitionSize`.
   *
   * For HNSW, we recommend a small number of partitions. Setting this to 1 works
   * well for most tables. For very large tables, training just one HNSW graph
   * will require too much memory. Each partition becomes its own HNSW graph, so
   * setting this value higher reduces the peak memory use of training.
   *
   */
  numPartitions?: number;

  /**
   * The target number of rows in each IVF partition.
   *
   * This is an alternative to `numPartitions`. When it is set and
   * `numPartitions` is not, the number of partitions is derived by dividing
   * the number of rows by this value. When both are set, `numPartitions` is
   * used and this value is ignored. When neither is set, the target is
   * 1,048,576 rows.
   *
   * Larger partitions mean fewer of them, which makes the first part of the
   * search (picking the right partitions) faster and the second part
   * (searching within a partition) slower.
   */
  targetPartitionSize?: number;

  /**
   * Max iterations to train kmeans.
   *
   * The default value is 50.
   *
   * When training an IVF index we use kmeans to calculate the partitions.  This parameter
   * controls how many iterations of kmeans to run.
   *
   * Increasing this might improve the quality of the index but in most cases the parameter
   * is unused because kmeans will converge with fewer iterations.  The parameter is only
   * used in cases where kmeans does not appear to converge.  In those cases it is unlikely
   * that setting this larger will lead to the index converging anyways.
   *
   */
  maxIterations?: number;

  /**
   * The rate used to calculate the number of training vectors for kmeans.
   *
   * Default value is 256.
   *
   * When an IVF index is trained, we need to calculate partitions.  These are groups
   * of vectors that are similar to each other.  To do this we use an algorithm called kmeans.
   *
   * Running kmeans on a large dataset can be slow.  To speed this up we run kmeans on a
   * random sample of the data.  This parameter controls the size of the sample.  The total
   * number of vectors used to train the index is `sample_rate * num_partitions`.
   *
   * Increasing this value might improve the quality of the index but in most cases the
   * default should be sufficient.
   *
   */
  sampleRate?: number;

  /**
   * The number of neighbors to select for each vector in the HNSW graph.
   *
   * The default value is 20.
   *
   * This value controls the tradeoff between search speed and accuracy.
   * The higher the value the more accurate the search but the slower it will be.
   *
   */
  m?: number;

  /**
   * The number of candidates to evaluate during the construction of the HNSW graph.
   *
   * The default value is 300.
   *
   * This value controls the tradeoff between build speed and accuracy.
   * The higher the value the more accurate the build but the slower it will be.
   * 150 to 300 is the typical range. 100 is a minimum for good quality search
   * results. In most cases, there is no benefit to setting this higher than 500.
   * This value should be set to a value that is not less than `ef` in the search phase.
   *
   */
  efConstruction?: number;
}

/**
 * Options to create an `IVF_FLAT` index
 */
export interface IvfFlatOptions {
  /**
   * The number of IVF partitions to create.
   *
   * This value should generally scale with the number of rows in the dataset.
   * When set, this takes precedence over `targetPartitionSize`. When omitted,
   * the partition count is derived from `targetPartitionSize`, which defaults
   * to 4096 rows for this index type.
   *
   * If this value is too large then the first part of the search (picking the
   * right partition) will be slow.  If this value is too small then the second
   * part of the search (searching within a partition) will be slow.
   */
  numPartitions?: number;

  /**
   * The target number of rows in each IVF partition.
   *
   * This is an alternative to `numPartitions`. When it is set and
   * `numPartitions` is not, the number of partitions is derived by dividing
   * the number of rows by this value. When both are set, `numPartitions` is
   * used and this value is ignored. When neither is set, the target is
   * 4096 rows.
   *
   * Larger partitions mean fewer of them, which makes the first part of the
   * search (picking the right partitions) faster and the second part
   * (searching within a partition) slower.
   */
  targetPartitionSize?: number;

  /**
   * Distance type to use to build the index.
   *
   * Default value is "l2".
   *
   * This is used when training the index to calculate the IVF partitions
   * (vectors are grouped in partitions with similar vectors according to this
   * distance type).
   *
   * The index can serve searches that use this metric. See
   * {@link VectorQuery.distanceType} for index selection and fallback.
   *
   * The following distance types are available:
   *
   * "l2" - Euclidean distance. This is a very common distance metric that
   * accounts for both magnitude and direction when determining the distance
   * between vectors. l2 distance has a range of [0, ∞).
   *
   * "cosine" - Cosine distance.  Cosine distance is a distance metric
   * calculated from the cosine similarity between two vectors. Cosine
   * similarity is a measure of similarity between two non-zero vectors of an
   * inner product space. It is defined to equal the cosine of the angle
   * between them.  Unlike l2, the cosine distance is not affected by the
   * magnitude of the vectors.  Cosine distance has a range of [0, 2].
   *
   * Note: the cosine distance is undefined when one (or both) of the vectors
   * are all zeros (there is no direction).  These vectors are invalid and may
   * never be returned from a vector search.
   *
   * "dot" - Dot product. Dot distance is the dot product of two vectors. Dot
   * distance has a range of (-∞, ∞). If the vectors are normalized (i.e. their
   * l2 norm is 1), then dot distance is equivalent to the cosine distance.
   *
   * "hamming" - Hamming distance. Hamming distance is a distance metric
   * calculated from the number of bits that are different between two vectors.
   * Hamming distance has a range of [0, dimension]. Note that the hamming distance
   * is only valid for binary vectors.
   */
  distanceType?: "l2" | "cosine" | "dot" | "hamming";

  /**
   * Max iteration to train IVF kmeans.
   *
   * When training an IVF FLAT index we use kmeans to calculate the partitions.  This parameter
   * controls how many iterations of kmeans to run.
   *
   * Increasing this might improve the quality of the index but in most cases these extra
   * iterations have diminishing returns.
   *
   * The default value is 50.
   */
  maxIterations?: number;

  /**
   * The number of vectors, per partition, to sample when training IVF kmeans.
   *
   * When an IVF FLAT index is trained, we need to calculate partitions.  These are groups
   * of vectors that are similar to each other.  To do this we use an algorithm called kmeans.
   *
   * Running kmeans on a large dataset can be slow.  To speed this up we run kmeans on a
   * random sample of the data.  This parameter controls the size of the sample.  The total
   * number of vectors used to train the index is `sample_rate * num_partitions`.
   *
   * Increasing this value might improve the quality of the index but in most cases the
   * default should be sufficient.
   *
   * The default value is 256.
   */
  sampleRate?: number;
}

export type BaseTokenizer =
  | "simple"
  | "whitespace"
  | "raw"
  | "ngram"
  | "code"
  | "icu"
  | "icu/split"
  | `jieba/${string}`
  | `lindera/${string}`;

/**
 * Options to create a Bloom filter index.
 */
export interface BloomFilterOptions {
  /**
   * The number of rows covered by each Bloom filter. Must be a positive safe integer.
   *
   * Defaults to 8192, unless overridden by Lance's
   * `LANCE_BLOOMFILTER_DEFAULT_NUMBER_OF_ITEMS` environment variable.
   */
  numberOfItems?: number;

  /**
   * The desired false-positive probability. Must be finite and strictly between zero and one.
   * Lower values use more space.
   *
   * Defaults to 0.00057, unless overridden by Lance's
   * `LANCE_BLOOMFILTER_DEFAULT_PROBABILITY` environment variable.
   */
  probability?: number;
}

/** The unit ranked as a document by full-text search. */
export type DocumentGranularity = "row" | "list_element";

/**
 * Options to create a full text search index
 */
export interface FtsOptions {
  /**
   * Index whole rows (the default), or each text element in a list separately.
   * List-element hits include their zero-based coordinates in `_doc_index`.
   * On Enterprise tables, list-element search requires server API 0.6.0 or later.
   */
  documentGranularity?: DocumentGranularity;

  /**
   * Whether to build the index with positions.
   * False by default.
   * If set to false, the index will not store the positions of the tokens in the text,
   * which will make the index smaller and faster to build, but will not support phrase queries.
   */
  withPosition?: boolean;

  /**
   * The tokenizer to use when building the index.
   * The default is "simple".
   *
   * The following tokenizers are available:
   *
   * "simple" - Simple tokenizer. This tokenizer splits the text into tokens using whitespace and punctuation as a delimiter.
   *
   * "whitespace" - Whitespace tokenizer. This tokenizer splits the text into tokens using whitespace as a delimiter.
   *
   * "raw" - Raw tokenizer. This tokenizer does not split the text into tokens and indexes the entire text as a single token.
   *
   * "code" - Code tokenizer. This tokenizer keeps snake_case and camelCase identifiers as single tokens.
   *
   * "icu" - ICU dictionary-based word segmentation.
   *
   * "icu/split" - ICU segmentation with simple-style delimiter splitting.
   */
  baseTokenizer?: BaseTokenizer;

  /**
   * language for stemming and stop words
   * this is only used when `stem` or `remove_stop_words` is true
   */
  language?: string;

  /**
   * maximum token length
   * tokens longer than this length will be ignored
   */
  maxTokenLength?: number;

  /**
   * whether to lowercase tokens
   */
  lowercase?: boolean;

  /**
   * whether to stem tokens
   */
  stem?: boolean;

  /**
   * whether to remove stop words
   */
  removeStopWords?: boolean;

  /**
   * Custom stop words that replace the built-in list for `language`.
   *
   * This option only affects tokenization when `removeStopWords` is true.
   *
   * `undefined` keeps the built-in language list. An empty array explicitly
   * replaces it with no stop words.
   */
  customStopWords?: string[];

  /**
   * Whether to convert accented characters to their ASCII equivalent,
   * such as "café" to "cafe".
   * True by default.
   */
  asciiFolding?: boolean;

  /**
   * ngram min length
   */
  ngramMinLength?: number;

  /**
   * ngram max length
   */
  ngramMaxLength?: number;

  /**
   * whether to only index the prefix of the token for ngram tokenizer
   */
  prefixOnly?: boolean;

  /**
   * Number of documents per compressed posting block.
   *
   * The default is 128. Supported values are 128 and 256. A value of 256 uses
   * the experimental FTS V3 format and may introduce breaking changes.
   */
  blockSize?: 128 | 256;

  /**
   * The analyzer family to use.
   *
   * "code" selects the code analyzer, which is the same as
   * `baseTokenizer: "code"`. "text" selects a text-family analyzer with the
   * selected `baseTokenizer`. When it is not set, the analyzer is inferred
   * from `baseTokenizer`.
   *
   * "code" cannot be combined with a `baseTokenizer` other than "simple" or
   * "code", and "text" cannot be combined with `baseTokenizer: "code"`.
   */
  analyzer?: "text" | "code";

  /**
   * Split code identifiers such as `camelCase` and `snake_case` into subwords.
   *
   * Setting this to true requires the code analyzer. The default is false, so
   * `analyzer: "code"` alone keeps identifiers whole.
   *
   * Note: with the default `preserveOriginal`, partial-identifier AND and
   * phrase queries on JSON columns can miss matches
   * (https://github.com/lance-format/lance/issues/9674). Spell phrase queries
   * with the same identifier boundaries as the indexed text
   * (https://github.com/lance-format/lance/issues/9658).
   */
  splitIdentifiers?: boolean;

  /**
   * Split identifier subwords at letter and number boundaries, for example
   * `utf8` into `utf` and `8`.
   *
   * The code analyzer default is true, but this only takes effect when
   * `splitIdentifiers` is true.
   */
  splitOnNumerics?: boolean;

  /**
   * Also index the complete identifier next to its subwords.
   *
   * The code analyzer default is true, but this only takes effect when
   * `splitIdentifiers` is true.
   */
  preserveOriginal?: boolean;

  /**
   * Index code operators such as `::`, `->` and `!=`.
   *
   * The code analyzer default is false.
   */
  indexOperators?: boolean;
}

/**
 * Options to create an `RTREE` index
 */
export interface RTreeOptions {
  /**
   * The maximum number of entries in each R-tree page.
   *
   * Must be at least 2. The default is 4096.
   */
  pageSize?: number;
}

export class Index {
  private readonly inner: LanceDbIndex;
  private constructor(inner: LanceDbIndex) {
    this.inner = inner;
  }

  private static fromNative(build: () => LanceDbIndex): Index {
    try {
      return new Index(build());
    } catch (error) {
      throw materializeLanceError(error);
    }
  }

  /**
   * Create an IvfPq index
   *
   * This index stores a compressed (quantized) copy of every vector.  These vectors
   * are grouped into partitions of similar vectors.  Each partition keeps track of
   * a centroid which is the average value of all vectors in the group.
   *
   * During a query the centroids are compared with the query vector to find the closest
   * partitions.  The compressed vectors in these partitions are then searched to find
   * the closest vectors.
   *
   * The compression scheme is called product quantization.  Each vector is divided into
   * subvectors and then each subvector is quantized into a small number of bits.  the
   * parameters `num_bits` and `num_subvectors` control this process, providing a tradeoff
   * between index size (and thus search speed) and index accuracy.
   *
   * The partitioning process is called IVF and the `num_partitions` parameter controls how
   * many groups to create.
   *
   * Note that training an IVF PQ index on a large dataset is a slow operation and
   * currently is also a memory intensive operation.
   */
  static ivfPq(options?: Partial<IvfPqOptions>) {
    validateU32Integer(options?.numPartitions, "numPartitions");
    validateU32Integer(options?.numSubVectors, "numSubVectors");
    validateU32Integer(options?.numBits, "numBits");
    validateU32Integer(options?.maxIterations, "maxIterations");
    validateU32Integer(options?.sampleRate, "sampleRate");
    validateU32Integer(options?.targetPartitionSize, "targetPartitionSize");
    return Index.fromNative(() =>
      LanceDbIndex.ivfPq(
        options?.distanceType,
        options?.numPartitions,
        options?.numSubVectors,
        options?.numBits,
        options?.maxIterations,
        options?.sampleRate,
        options?.targetPartitionSize,
      ),
    );
  }

  /**
   * Create an IvfRq index
   *
   * IVF-RQ (RabitQ Quantization) compresses vectors using RabitQ quantization
   * and organizes them into IVF partitions.
   *
   * The compression scheme is called RabitQ quantization. Each dimension is quantized into a small number of bits.
   * The parameters `num_bits` and `num_partitions` control this process, providing a tradeoff
   * between index size (and thus search speed) and index accuracy.
   *
   * The partitioning process is called IVF and the `num_partitions` parameter controls how
   * many groups to create.
   *
   * Note that training an IVF RQ index on a large dataset is a slow operation and
   * currently is also a memory intensive operation.
   */
  static ivfRq(options?: Partial<IvfRqOptions>) {
    validateU32Integer(options?.numPartitions, "numPartitions");
    validateU32Integer(options?.numBits, "numBits");
    validateU32Integer(options?.maxIterations, "maxIterations");
    validateU32Integer(options?.sampleRate, "sampleRate");
    validateU32Integer(options?.targetPartitionSize, "targetPartitionSize");
    return Index.fromNative(() =>
      LanceDbIndex.ivfRq(
        options?.distanceType,
        options?.numPartitions,
        options?.numBits,
        options?.maxIterations,
        options?.sampleRate,
        options?.targetPartitionSize,
      ),
    );
  }

  /**
   * Create an IvfSq index. Older Enterprise servers may reject `IVF_SQ`.
   *
   * IVF-SQ (Scalar Quantization) compresses vectors using scalar quantization
   * and organizes the quantized vectors into IVF partitions. It offers a
   * balance between search speed and storage efficiency while keeping good
   * recall.
   *
   * The partitioning process is called IVF and the `num_partitions` parameter
   * controls how many groups to create.
   *
   * Note that training an IVF SQ index on a large dataset is a slow operation and
   * currently is also a memory intensive operation.
   */
  static ivfSq(options?: Partial<IvfSqOptions>) {
    validateU32Integer(options?.numPartitions, "numPartitions");
    validateU32Integer(options?.maxIterations, "maxIterations");
    validateU32Integer(options?.sampleRate, "sampleRate");
    validateU32Integer(options?.targetPartitionSize, "targetPartitionSize");
    return Index.fromNative(() =>
      LanceDbIndex.ivfSq(
        options?.distanceType,
        options?.numPartitions,
        options?.maxIterations,
        options?.sampleRate,
        options?.targetPartitionSize,
      ),
    );
  }

  /**
   * Create an IvfFlat index
   *
   * This index groups vectors into partitions of similar vectors.  Each partition keeps track of
   * a centroid which is the average value of all vectors in the group.
   *
   * During a query the centroids are compared with the query vector to find the closest
   * partitions.  The vectors in these partitions are then searched to find
   * the closest vectors.
   *
   * The partitioning process is called IVF and the `num_partitions` parameter controls how
   * many groups to create.
   *
   * Note that training an IVF FLAT index on a large dataset is a slow operation and
   * currently is also a memory intensive operation.
   */
  static ivfFlat(options?: Partial<IvfFlatOptions>) {
    validateU32Integer(options?.numPartitions, "numPartitions");
    validateU32Integer(options?.maxIterations, "maxIterations");
    validateU32Integer(options?.sampleRate, "sampleRate");
    validateU32Integer(options?.targetPartitionSize, "targetPartitionSize");
    return Index.fromNative(() =>
      LanceDbIndex.ivfFlat(
        options?.distanceType,
        options?.numPartitions,
        options?.maxIterations,
        options?.sampleRate,
        options?.targetPartitionSize,
      ),
    );
  }

  /**
   * Create a btree index
   *
   * A btree index is an index on a scalar columns.  The index stores a copy of the column
   * in sorted order.  A header entry is created for each block of rows (currently the
   * block size is fixed at 4096).  These header entries are stored in a separate
   * cacheable structure (a btree).  To search for data the header is used to determine
   * which blocks need to be read from disk.
   *
   * For example, a btree index in a table with 1Bi rows requires sizeof(Scalar) * 256Ki
   * bytes of memory and will generally need to read sizeof(Scalar) * 4096 bytes to find
   * the correct row ids.
   *
   * This index is good for scalar columns with mostly distinct values and does best when
   * the query is highly selective.
   *
   * The btree index does not currently have any parameters though parameters such as the
   * block size may be added in the future.
   */
  static btree() {
    return Index.fromNative(() => LanceDbIndex.btree());
  }

  /**
   * Create a bitmap index.
   *
   * A `Bitmap` index stores a bitmap for each distinct value in the column for every row.
   *
   * This index works best for low-cardinality columns, where the number of unique values
   * is small (i.e., less than a few hundreds).
   */
  static bitmap() {
    return Index.fromNative(() => LanceDbIndex.bitmap());
  }

  /**
   * Create a label list index.
   *
   * LabelList index is a scalar index that can be used on `List<T>` columns to
   * support queries with `array_has_all` and `array_has_any`
   * using an underlying bitmap index.
   */
  static labelList() {
    return Index.fromNative(() => LanceDbIndex.labelList());
  }

  /**
   * Create an FM-Index.
   *
   * An FM-Index is a scalar index on string or binary columns that accelerates
   * substring search, i.e. `contains(col, 'needle')`. Unlike the tokenized
   * full-text-search index, it matches arbitrary substrings of the raw bytes.
   */
  static fm() {
    return Index.fromNative(() => LanceDbIndex.fm());
  }

  /**
   * Create an RTree index.
   *
   * An RTree index is a scalar index on a GeoArrow geometry column, that is, a
   * column whose Arrow field metadata sets `ARROW:extension:name` to a GeoArrow
   * type such as `geoarrow.point`, `geoarrow.polygon` or `geoarrow.wkb`. It
   * stores the bounding box of each geometry and accelerates spatial filters.
   *
   * The index accelerates `ST_Intersects`, `ST_Contains`, `ST_Within`,
   * `ST_Touches`, `ST_Crosses`, `ST_Overlaps`, `ST_Covers` and `ST_CoveredBy`
   * between the indexed column and a constant geometry, in either argument
   * order, for example
   * `ST_Within(geom, ST_GeomFromText('POLYGON ((...))'))`, as well as
   * `geom IS NULL`. These filters can be combined with other conditions using
   * `AND`.
   *
   * See the R-tree section of https://docs.lancedb.com/indexing/scalar-index
   * for storing geometry, the other spatial functions, and spatial filters on
   * vector search.
   *
   * Remote tables send the `RTREE` index type to the server, which must
   * support it.
   *
   * @example
   * ```ts
   * await table.createIndex("geom", { config: Index.rtree() });
   * await table
   *   .query()
   *   .where("ST_Intersects(geom, ST_GeomFromText('POLYGON ((0 0, 4 0, 0 4, 0 0))'))")
   *   .toArray();
   * ```
   */
  static rtree(options?: Partial<RTreeOptions>) {
    const pageSize = options?.pageSize;
    // napi converts a number to u32 by wrapping, so -1 would arrive as
    // 4294967295; reject anything that is not a valid page size first.
    if (
      pageSize !== undefined &&
      !(Number.isInteger(pageSize) && pageSize >= 2 && pageSize <= 0xffffffff)
    ) {
      throw new Error(
        `RTree page_size must be at least 2, at most 4294967295, and an integer, got ${pageSize}`,
      );
    }
    return Index.fromNative(() => LanceDbIndex.rtree(pageSize));
  }

  /**
   * Create an NGram index.
   *
   * An `NGram` index is a scalar index on a UTF-8 string column that accelerates
   * substring filters such as `contains(col, 'needle')`, along with some `LIKE`
   * and regular-expression predicates. It tokenizes values into overlapping
   * character trigrams and narrows a scan to the rows that share the query's
   * trigrams. The exact predicate is then evaluated on those candidates.
   * Queries shorter than three characters fall back to a scan.
   *
   * @example
   * ```ts
   * await table.createIndex("text", { config: Index.ngram() });
   * const rows = await table.query().where("contains(text, 'needle')").toArray();
   * ```
   */
  static ngram() {
    return Index.fromNative(() => LanceDbIndex.ngram());
  }

  /**
   * Create a scalar index of a type recognized by a registered database plugin.
   *
   * Use this for index types without a dedicated factory on `Index`.
   * Prefer a dedicated factory when one is available.
   *
   * An unknown plugin name or invalid parameters cause `createIndex` to fail.
   *
   * @param indexType - The index type, case-insensitive.
   *   Surrounding whitespace is ignored. Must not be empty.
   * @param params - The index parameters, as an object or as a string
   *   holding a JSON object. They are passed as given. Each plugin defines
   *   its parameters and defaults; refer to the plugin's documentation
   *   for guidance.
   * @throws If `indexType` is empty, or `params` is not a JSON object.
   *
   * @example
   * ```ts
   * await table.createIndex("id", {
   *   config: Index.plugin("bloomfilter", { number_of_items: 4096 }),
   * });
   * ```
   */
  static plugin(indexType: string, params?: Record<string, unknown> | string) {
    const paramsJson =
      params === undefined || typeof params === "string"
        ? params
        : JSON.stringify(params);
    return Index.fromNative(() => LanceDbIndex.plugin(indexType, paramsJson));
  }

  /**
   * Create a ZoneMap index.
   *
   * This index stores min/max summaries for ranges of rows and skips ranges that
   * cannot match a filter. It works best for numeric or temporal columns whose
   * values are correlated with row order, such as timestamps or sequential IDs.
   *
   * For strings, binary data, and supported types wider than eight bytes, this
   * index uses per-fragment write seeds. By default, these use version 0 and do
   * not activate the version 1 table capability.
   *
   * A commit that explicitly sets the table configuration key
   * `lance.zone_write_seeds.version` to `"1"` activates a persistent reader and
   * writer capability. Upgrade all readers and writers before opting in: clients
   * that do not support this capability cannot access the resulting snapshots.
   * Dropping the index or restoring an older version does not remove the
   * capability from subsequent snapshots.
   *
   * @example
   * ```ts
   * await table.createIndex("timestamp", { config: Index.zoneMap() });
   * ```
   */
  static zoneMap() {
    return Index.fromNative(() => LanceDbIndex.zoneMap());
  }

  /**
   * Create a Bloom filter index.
   *
   * Bloom filters accelerate equality and membership filters by skipping groups
   * of rows that cannot match. Candidate rows are checked to remove false
   * positives. This index uses less space than a btree or bitmap index, but does
   * not accelerate range filters. Unset options use Lance's defaults.
   *
   * @example
   * Tuning a Bloom filter on an Embedded table:
   *
   * ```ts
   * await table.createIndex("id", {
   *   config: Index.bloomFilter({ numberOfItems: 4096, probability: 0.01 }),
   * });
   * ```
   */
  static bloomFilter(options?: BloomFilterOptions) {
    return Index.fromNative(() =>
      LanceDbIndex.bloomFilter(options?.numberOfItems, options?.probability),
    );
  }

  /**
   * Create a full text search index
   *
   * A full text search index is an index on a string column, so that you can conduct full
   * text searches on the column.
   *
   * The results of a full text search are ordered by relevance measured by BM25.
   *
   * You can combine filters with full text search.
   *
   * @example
   * ```ts
   * await table.createIndex("passages", {
   *   config: Index.fts({ documentGranularity: "list_element" }),
   * });
   * const hits = await table.search(new MatchQuery("ocean", "passages", {
   *   documentGranularity: "list_element",
   * })).toArray();
   * ```
   */
  static fts(options?: Partial<FtsOptions>) {
    validateU32Integer(options?.maxTokenLength, "maxTokenLength");
    validateU32Integer(options?.ngramMinLength, "ngramMinLength");
    validateU32Integer(options?.ngramMaxLength, "ngramMaxLength");
    validateU32Integer(options?.blockSize, "blockSize");
    return Index.fromNative(() =>
      LanceDbIndex.fts(
        options?.withPosition,
        options?.baseTokenizer,
        options?.language,
        options?.maxTokenLength,
        options?.lowercase,
        options?.stem,
        options?.removeStopWords,
        options?.customStopWords,
        options?.asciiFolding,
        options?.ngramMinLength,
        options?.ngramMaxLength,
        options?.prefixOnly,
        options?.blockSize,
        options?.analyzer,
        options?.splitIdentifiers,
        options?.splitOnNumerics,
        options?.preserveOriginal,
        options?.indexOperators,
        options?.documentGranularity,
      ),
    );
  }

  /**
   *
   * Create an HNSW-PQ index on an Embedded table.
   *
   * HNSW-PQ stands for Hierarchical Navigable Small World - Product Quantization.
   * It is a variant of the HNSW algorithm that uses product quantization to compress
   * the vectors.
   *
   */
  static hnswPq(options?: Partial<HnswPqOptions>) {
    validateU32Integer(options?.numPartitions, "numPartitions");
    validateU32Integer(options?.numSubVectors, "numSubVectors");
    validateU32Integer(options?.numBits, "numBits");
    validateU32Integer(options?.maxIterations, "maxIterations");
    validateU32Integer(options?.sampleRate, "sampleRate");
    validateU32Integer(options?.m, "m");
    validateU32Integer(options?.efConstruction, "efConstruction");
    validateU32Integer(options?.targetPartitionSize, "targetPartitionSize");
    return Index.fromNative(() =>
      LanceDbIndex.hnswPq(
        options?.distanceType,
        options?.numPartitions,
        options?.numSubVectors,
        options?.maxIterations,
        options?.sampleRate,
        options?.m,
        options?.efConstruction,
        options?.targetPartitionSize,
        options?.numBits,
      ),
    );
  }

  /**
   *
   * Create a hnswSq index
   *
   * HNSW-SQ stands for Hierarchical Navigable Small World - Scalar Quantization.
   * It is a variant of the HNSW algorithm that uses scalar quantization to compress
   * the vectors.
   *
   */
  static hnswSq(options?: Partial<HnswSqOptions>) {
    validateU32Integer(options?.numPartitions, "numPartitions");
    validateU32Integer(options?.maxIterations, "maxIterations");
    validateU32Integer(options?.sampleRate, "sampleRate");
    validateU32Integer(options?.m, "m");
    validateU32Integer(options?.efConstruction, "efConstruction");
    validateU32Integer(options?.targetPartitionSize, "targetPartitionSize");
    return Index.fromNative(() =>
      LanceDbIndex.hnswSq(
        options?.distanceType,
        options?.numPartitions,
        options?.maxIterations,
        options?.sampleRate,
        options?.m,
        options?.efConstruction,
        options?.targetPartitionSize,
      ),
    );
  }
}

/**
 * One index build progress event, delivered to the `progress` callback in
 * {@link IndexOptions}.
 */
export interface IndexBuildProgressEvent {
  /** `"start"`, `"progress"`, or `"complete"`. */
  event: "start" | "progress" | "complete";
  /** The build stage, such as `"train_ivf"`. */
  stage: string;
  /** Work completed in this stage. Unset when unknown. */
  completed?: number;
  /** Total work in this stage. Unset when unknown. */
  total?: number;
  /** Unit of `completed` and `total`, such as `"iterations"`. Unset when unknown. */
  unit?: string;
}

export interface IndexOptions {
  /**
   * Advanced index configuration
   *
   * This option allows you to specify a specific index to create and also
   * allows you to pass in configuration for training the index.
   *
   * See the static methods on Index for details on the various index types.
   *
   * If this is not supplied then column data type(s) and column statistics
   * will be used to determine the most useful kind of index to create.
   */
  config?: Index;
  /**
   * Whether to replace the existing index
   *
   * If this is false, and another index already exists on the same columns
   * and the same name, then an error will be returned.  This is true even if
   * that index is out of date.
   *
   * The default is true
   *
   * {@link IndexOptions.existOk} takes precedence over this option.
   */
  replace?: boolean;

  /**
   * Preserve an existing index with the requested or derived name.
   *
   * If an index with the same name already exists, `createIndex` succeeds
   * without changing it, even when the new request has a different
   * configuration. This takes precedence over `replace` and keeps the existing
   * definition and build. A skipped creation does not rebuild the index or add
   * a table version, so it is safe to call repeatedly.
   *
   * The name is {@link IndexOptions.name} when set, and otherwise derived from
   * the column, as in `${column}_idx`. An index on the same column under a
   * different name is not matched.
   *
   * LanceDB Enterprise needs a server that supports this option. Without
   * `existOk` the behavior is unchanged.
   *
   * The default is false
   */
  existOk?: boolean;

  /**
   * Timeout in seconds to wait for index creation to complete.
   *
   * Only applies to LanceDB Enterprise tables, which build the index in the
   * background.
   * If not specified, `createIndex` returns once the build is scheduled.
   * LanceDB Embedded tables always build the index before `createIndex` returns.
   */
  waitTimeoutSeconds?: number;

  /**
   * Optional custom name for the index.
   *
   * If not provided, a default name will be generated based on the column name.
   * Existing and generated names remain addressable through index operations,
   * except that remote tables reject empty names, `.` and `..` to prevent URL
   * path normalization. Existing `.` or `..` indices on managed tables require
   * server-side cleanup, or a native connection with direct dataset access.
   */
  name?: string;

  /**
   * Whether to train the index with existing data.
   *
   * If true (default), the index will be trained with existing data in the table.
   * If false, the index will be created empty and populated as new data is added.
   *
   * Note: This option is only supported for scalar indices. Vector indices always train.
   */
  train?: boolean;

  /**
   * Callback for LanceDB Embedded index builds.
   *
   * Each stage of the build reports a `start` event, `progress` events, and a
   * `complete` event. Counts and units that are not known are unset. Updates
   * and completion keep the stage's known total and unit, and completion
   * includes the most recently reported count.
   *
   * The build waits for the callback to return on each event, so every event
   * arrives before `createIndex` resolves, or before the job from
   * `createIndexAsync` finishes waiting. If the callback returns a promise,
   * the build does not wait for it to settle. With this option set,
   * `createIndexAsync` keeps the Node.js event loop alive until the build
   * ends.
   *
   * When you build an index from a worker thread with this option set, keep
   * the worker alive until the build finishes. If the worker is terminated
   * while an event is waiting to be delivered, the build may never finish.
   *
   * If the callback throws or returns a rejected promise, the error is logged
   * with `console.warn` and the build continues.
   *
   * LanceDB Enterprise tables reject this option. To track an Enterprise
   * build, use {@link Table.createIndexAsync} and wait on its job.
   *
   * @example
   * ```ts
   * await table.createIndex("vector", {
   *   config: Index.ivfPq(),
   *   progress: (event) => console.log(event.stage, event.event, event.completed, event.total),
   * });
   * ```
   */
  progress?: (event: IndexBuildProgressEvent) => void;
}
