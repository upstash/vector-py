import httpx
import pytest

from upstash_vector.errors import UpstashError
from upstash_vector.http import execute_with_parameters, execute_with_parameters_async


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "status, content, message",
    [
        (504, b"<html>Gateway Timeout</html>", "HTTP 504"),
        (503, b"", "HTTP 503"),
        (429, b'{"message": "rate limited"}', "HTTP 429"),
        (502, b'{"result": []}', "HTTP 502"),
        (400, b'{"error": "invalid vector"}', "invalid vector"),
    ],
)
async def test_http_errors_are_reported_without_retrying(status, content, message):
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        return httpx.Response(status, content=content)

    url = "https://vector.example.com/query"
    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(UpstashError, match=message):
            execute_with_parameters(url, client, {}, 2, 0, {})
    assert len(calls) == 1

    calls.clear()
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(handler)
    ) as async_client:
        with pytest.raises(UpstashError, match=message):
            await execute_with_parameters_async(async_client, url, {}, 2, 0, {})
    assert len(calls) == 1
