import numpy as np

from upstash_vector.types import SparseVector, Vector
from upstash_vector.utils import (
    query_requests_to_payload,
    sequence_to_vectors,
    vectors_to_payload,
)


def test_upsert_reads_the_current_vector_values_on_each_call() -> None:
    dense = np.array([0.1, 0.2])
    indices = np.array([1, 2])
    values = np.array([0.3, 0.4])
    sparse = SparseVector(indices, values)
    vector = Vector(id="doc", vector=dense, sparse_vector=sparse)

    first, _ = vectors_to_payload(sequence_to_vectors([vector]))
    dense[0] = 0.5
    indices[1] = 3
    values[1] = 0.6
    second, _ = vectors_to_payload(sequence_to_vectors([vector]))

    assert first[0]["vector"] == [0.1, 0.2]
    assert first[0]["sparseVector"] == {"indices": [1, 2], "values": [0.3, 0.4]}
    assert second[0]["vector"] == [0.5, 0.2]
    assert second[0]["sparseVector"] == {"indices": [1, 3], "values": [0.3, 0.6]}
    assert vector.vector is dense
    assert vector.sparse_vector is sparse


def test_batch_query_preserves_the_callers_sparse_arrays() -> None:
    indices = np.array([3])
    values = np.array([0.5])
    sparse = SparseVector(indices, values)

    _, payload = query_requests_to_payload([{"sparse_vector": sparse}])

    assert payload == [{"sparseVector": {"indices": [3], "values": [0.5]}}]
    assert sparse.indices is indices
    assert sparse.values is values
