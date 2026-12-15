# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors


def test_streaming_zero_copy():
    samples = []
    # --8<-- [start:streaming_zero_copy]
    import lancedb
    import pyarrow as pa
    import torch
    from lancedb.streaming import StreamingDataset
    from torch.utils.data import DataLoader

    db = lancedb.connect("memory://")
    vectors = pa.array([[1, 2], [3, 4], [5, 6]], type=pa.list_(pa.float32(), 2))
    table = db.create_table("samples", pa.table({"vector": vectors}))

    def tensor_rows(batch: pa.RecordBatch):
        column = batch.column("vector")
        values = torch.from_dlpack(column.flatten())
        return values.view(len(column), column.type.list_size).unbind(0)

    dataset = StreamingDataset(
        table,
        columns=["vector"],
        shuffle=False,
        read_batch_size=2,
        transform=tensor_rows,
    )
    loader = DataLoader(dataset, batch_size=None, num_workers=0)
    for vector in loader:
        print(vector)
        # --8<-- [end:streaming_zero_copy]
        samples.append(vector)

    assert [sample.tolist() for sample in samples] == vectors.to_pylist()
    for sample in samples:
        assert sample.dtype == torch.float32
        assert sample.shape == (2,)

    # A sliced batch starts partway through the original Arrow buffer.
    batch = pa.record_batch({"vector": vectors.slice(1)})
    rows = tensor_rows(batch)
    start = vectors.values.buffers()[1].address
    for i, row in enumerate(DataLoader(rows, batch_size=None), start=1):
        assert row.data_ptr() == start + i * row.numel() * row.element_size()

    stacked = next(iter(DataLoader(rows, batch_size=2)))
    assert stacked.data_ptr() != rows[0].data_ptr()
    assert stacked.tolist() == [[3, 4], [5, 6]]
