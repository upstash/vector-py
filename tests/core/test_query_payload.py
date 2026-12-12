import json
from typing import Any, List, Tuple, cast

import httpx
import pytest

from upstash_vector import AsyncIndex, Index
from upstash_vector.errors import ClientError
from upstash_vector.types import (
    FusionAlgorithm,
    QueryMode,
    QueryRequest,
    WeightingStrategy,
)
from upstash_vector.utils import query_requests_to_payload

BASE = "https://vector.example.com"


def test_query_requests_to_payload_rejects_vector_then_data() -> None:
    with pytest.raises(ClientError, match="cannot be mixed"):
        query_requests_to_payload(
            [
                {"vector": [0.1, 0.2]},
                {"data": "hello"},
            ]
        )


def test_query_requests_to_payload_rejects_sparse_vector_then_data() -> None:
    with pytest.raises(ClientError, match="cannot be mixed"):
        query_requests_to_payload(
            [
                {"sparse_vector": ([0, 2], [0.5, 0.8])},
                {"data": "hello"},
            ]
        )


def test_query_requests_to_payload_rejects_data_then_vector() -> None:
    with pytest.raises(ClientError, match="cannot be mixed"):
        query_requests_to_payload(
            [
                {"data": "hello"},
                {"vector": [0.1, 0.2]},
            ]
        )


def test_query_requests_to_payload_allows_homogeneous_batches() -> None:
    is_vector, vector_payloads = query_requests_to_payload(
        [
            {"vector": [0.1, 0.2]},
            {"sparse_vector": ([1], [0.4])},
        ]
    )
    assert is_vector is True
    assert len(vector_payloads) == 2

    is_vector_data, data_payloads = query_requests_to_payload(
        [
            {"data": "first"},
            {"data": "second"},
        ]
    )
    assert is_vector_data is False
    assert data_payloads == [{"data": "first"}, {"data": "second"}]


def test_query_requests_to_payload_serializes_query_mode() -> None:
    is_vector, payloads = query_requests_to_payload(
        [
            {"data": "dense query", "query_mode": QueryMode.DENSE},
            {"data": "sparse query", "query_mode": QueryMode.SPARSE},
            {"data": "hybrid query", "query_mode": QueryMode.HYBRID},
            {"data": "default query"},
        ]
    )
    assert is_vector is False
    assert payloads == [
        {"data": "dense query", "queryMode": "DENSE"},
        {"data": "sparse query", "queryMode": "SPARSE"},
        {"data": "hybrid query", "queryMode": "HYBRID"},
        {"data": "default query"},
    ]


def test_query_requests_to_payload_ignores_none_optional_enums() -> None:
    queries = cast(
        List[QueryRequest],
        [
            {
                "vector": [0.1, 0.2],
                "weighting_strategy": None,
                "fusion_algorithm": None,
                "query_mode": None,
            },
            {
                "sparse_vector": ([0, 1], [0.5, 0.2]),
                "weighting_strategy": WeightingStrategy.IDF,
                "fusion_algorithm": FusionAlgorithm.DBSF,
            },
        ],
    )
    is_vector, payloads = query_requests_to_payload(queries)
    assert is_vector is True
    assert payloads == [
        {"vector": [0.1, 0.2]},
        {
            "sparseVector": {"indices": [0, 1], "values": [0.5, 0.2]},
            "weightingStrategy": "IDF",
            "fusionAlgorithm": "DBSF",
        },
    ]


def test_query_many_sends_query_mode() -> None:
    captured: List[Tuple[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        captured.append((request.url.path, body))
        if isinstance(body, list):
            return httpx.Response(200, json={"result": [[] for _ in body]})
        return httpx.Response(200, json={"result": []})

    index = Index(url=BASE, token="token", retries=0, allow_telemetry=False)
    index._client = httpx.Client(transport=httpx.MockTransport(handler))

    index.query_many(
        queries=[
            {"data": "first", "query_mode": QueryMode.SPARSE},
            {"data": "second", "query_mode": QueryMode.DENSE},
        ]
    )
    index.query_many(
        queries=[
            {"data": "single", "query_mode": QueryMode.SPARSE},
        ]
    )

    assert captured[0] == (
        "/query-data",
        [
            {"data": "first", "queryMode": "SPARSE"},
            {"data": "second", "queryMode": "DENSE"},
        ],
    )
    assert captured[1][0] == "/query-data"
    assert captured[1][1]["data"] == "single"
    assert captured[1][1]["queryMode"] == "SPARSE"


@pytest.mark.asyncio
async def test_query_many_sends_query_mode_async() -> None:
    captured: List[Tuple[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        captured.append((request.url.path, body))
        if isinstance(body, list):
            return httpx.Response(200, json={"result": [[] for _ in body]})
        return httpx.Response(200, json={"result": []})

    index = AsyncIndex(url=BASE, token="token", retries=0, allow_telemetry=False)
    index._client = httpx.AsyncClient(transport=httpx.MockTransport(handler))

    await index.query_many(
        queries=[
            {"data": "first", "query_mode": QueryMode.DENSE},
            {"data": "second", "query_mode": QueryMode.HYBRID},
        ]
    )

    assert captured == [
        (
            "/query-data",
            [
                {"data": "first", "queryMode": "DENSE"},
                {"data": "second", "queryMode": "HYBRID"},
            ],
        )
    ]
