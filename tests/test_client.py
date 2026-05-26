"""Tests for ProviderClient retry behavior."""

import asyncio
import json
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest

from src.proxy.client import ProviderClient, ProviderError
from src.proxy.config import Settings


@pytest.fixture
def settings():
    return Settings(
        provider_api_key="test-key",
        provider_base_url="http://mock-provider",
        provider_max_retries=3,
    )


@pytest.fixture
def client(settings):
    return ProviderClient(settings)


@pytest.mark.asyncio
async def test_complete_retry_on_429(client):
    """Should retry on 429 and succeed on subsequent attempt."""
    responses = [
        MagicMock(status_code=429, text="Rate limited"),
        MagicMock(status_code=200, json=lambda: {"id": "test", "choices": [{"message": {"content": "Hello"}}]}),
    ]
    client._client.post = AsyncMock(side_effect=responses)

    result = await client.complete({"messages": [{"role": "user", "content": "Hi"}]})
    assert result["choices"][0]["message"]["content"] == "Hello"
    assert client._client.post.call_count == 2


@pytest.mark.asyncio
async def test_complete_retry_on_500(client):
    """Should retry on 500 and succeed."""
    responses = [
        MagicMock(status_code=500, text="Internal Error"),
        MagicMock(status_code=200, json=lambda: {"id": "test", "choices": []}),
    ]
    client._client.post = AsyncMock(side_effect=responses)

    result = await client.complete({"messages": []})
    assert result["id"] == "test"


@pytest.mark.asyncio
async def test_complete_retry_exhausted(client):
    """Should raise after max retries on 429."""
    responses = [
        MagicMock(status_code=429, text="Rate limited"),
        MagicMock(status_code=429, text="Rate limited"),
        MagicMock(status_code=429, text="Rate limited"),
    ]
    client._client.post = AsyncMock(side_effect=responses)

    with pytest.raises(ProviderError) as exc_info:
        await client.complete({})
    assert exc_info.value.status_code == 429
    assert client._client.post.call_count == 3


@pytest.mark.asyncio
async def test_complete_non_retryable_error(client):
    """Should not retry on 400."""
    response = MagicMock(status_code=400, text="Bad request")
    client._client.post = AsyncMock(return_value=response)

    with pytest.raises(ProviderError) as exc_info:
        await client.complete({})
    assert exc_info.value.status_code == 400
    assert client._client.post.call_count == 1


@pytest.mark.asyncio
async def test_complete_transport_error_retry(client):
    """Should retry on transport error."""
    client._client.post = AsyncMock(side_effect=[
        httpx.TransportError("Connection refused"),
        MagicMock(status_code=200, json=lambda: {"result": "ok"}),
    ])

    result = await client.complete({})
    assert result["result"] == "ok"
    assert client._client.post.call_count == 2


@pytest.mark.asyncio
async def test_complete_transport_error_exhausted(client):
    """Should raise after max retries on transport error."""
    client._client.post = AsyncMock(side_effect=[
        httpx.TransportError("Timeout"),
        httpx.TransportError("Timeout"),
        httpx.TransportError("Timeout"),
    ])

    with pytest.raises(ProviderError) as exc_info:
        await client.complete({})
    assert exc_info.value.status_code == 0
    assert "Timeout" in exc_info.value.message
    assert client._client.post.call_count == 3


@pytest.mark.asyncio
async def test_stream_retry_on_429(client):
    """Should retry stream on 429."""
    # We need to mock the streaming context manager
    resp_429 = MagicMock(status_code=429)
    resp_429.__aenter__ = AsyncMock(return_value=resp_429)
    resp_429.aread = AsyncMock(return_value=b"Rate limited")

    resp_200 = MagicMock(status_code=200)
    resp_200.__aenter__ = AsyncMock(return_value=resp_200)
    resp_200.aiter_lines = AsyncMock(return_value=["data: {"content":"hello"}", "data: [DONE]"])

    client._client.stream = AsyncMock(side_effect=[resp_429, resp_200])

    async for chunk in client.stream({}):
        assert chunk["content"] == "hello"
    assert client._client.stream.call_count == 2


@pytest.mark.asyncio
async def test_stream_retry_exhausted(client):
    """Should raise after max retries on stream 429."""
    resp_429 = MagicMock(status_code=429)
    resp_429.__aenter__ = AsyncMock(return_value=resp_429)
    resp_429.aread = AsyncMock(return_value=b"Rate limited")

    client._client.stream = AsyncMock(return_value=resp_429)

    with pytest.raises(ProviderError) as exc_info:
        async for _ in client.stream({}):
            pass
    assert exc_info.value.status_code == 429
