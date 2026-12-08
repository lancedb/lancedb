[**@lancedb/lancedb**](../README.md) • **Docs**

***

[@lancedb/lancedb](../globals.md) / IvfPqOptions

# Interface: IvfPqOptions

Options to create an `IVF_PQ` index

## Properties

### distanceType?

```ts
optional distanceType: "l2" | "cosine" | "dot";
```

Distance type to use to build the index.

Default value is "l2".

This is used when training the index to calculate the IVF partitions
(vectors are grouped in partitions with similar vectors according to this
distance type) and to calculate a subvector's code during quantization.

The distance type used to train an index MUST match the distance type used
to search the index.  Failure to do so will yield inaccurate results.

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

***

### kmeansAlgorithm?

```ts
optional kmeansAlgorithm: "lloyd" | "emeans";
```

The clustering algorithm used to train the IVF centroids and PQ codebooks: "lloyd" or "emeans".

"emeans" (mini-batch e-means) trains substantially faster than "lloyd" with comparable
recall. It supports only the "l2" and "cosine" distance types and ignores
`maxIterations`. IVF training uses it when more than 256 partitions are trained from a
sample; PQ codebooks use it when trained from scratch on at least 16 rows per code.

If unset, Lance's default ("lloyd") is used.

***

### maxIterations?

```ts
optional maxIterations: number;
```

Max iteration to train IVF kmeans.

When training an IVF PQ index we use kmeans to calculate the partitions.  This parameter
controls how many iterations of kmeans to run.

Increasing this might improve the quality of the index but in most cases these extra
iterations have diminishing returns.

The default value is 50.

***

### numBits?

```ts
optional numBits: number;
```

Number of bits per sub-vector.

This value controls how much each subvector is compressed.  The more bits the more
accurate the index will be but the slower search.  The default is 8 bits.

The number of bits must be 4 or 8.

***

### numPartitions?

```ts
optional numPartitions: number;
```

The number of IVF partitions to create.

This value should generally scale with the number of rows in the dataset.
When set, this takes precedence over `targetPartitionSize`. When omitted,
the partition count is derived from `targetPartitionSize`, which defaults
to 8192 rows for this index type.

If this value is too large then the first part of the search (picking the
right partition) will be slow.  If this value is too small then the second
part of the search (searching within a partition) will be slow.

***

### numSubVectors?

```ts
optional numSubVectors: number;
```

Number of sub-vectors of PQ.

This value controls how much the vector is compressed during the quantization step.
The more sub vectors there are the less the vector is compressed.  The default is
the dimension of the vector divided by 16.  If the dimension is not evenly divisible
by 16 we use the dimension divided by 8.

The above two cases are highly preferred.  Having 8 or 16 values per subvector allows
us to use efficient SIMD instructions.

If the dimension is not visible by 8 then we use 1 subvector.  This is not ideal and
will likely result in poor performance.

***

### sampleRate?

```ts
optional sampleRate: number;
```

The number of vectors, per partition, to sample when training IVF kmeans.

When an IVF PQ index is trained, we need to calculate partitions.  These are groups
of vectors that are similar to each other.  To do this we use an algorithm called kmeans.

Running kmeans on a large dataset can be slow.  To speed this up we run kmeans on a
random sample of the data.  This parameter controls the size of the sample.  The total
number of vectors used to train the index is `sample_rate * num_partitions`.

Increasing this value might improve the quality of the index but in most cases the
default should be sufficient.

The default value is 256.

***

### targetPartitionSize?

```ts
optional targetPartitionSize: number;
```

The target number of rows in each IVF partition.

This is an alternative to `numPartitions`. When it is set and
`numPartitions` is not, the number of partitions is derived by dividing
the number of rows by this value. When both are set, `numPartitions` is
used and this value is ignored. When neither is set, the target is
8192 rows.

Larger partitions mean fewer of them, which makes the first part of the
search (picking the right partitions) faster and the second part
(searching within a partition) slower.
