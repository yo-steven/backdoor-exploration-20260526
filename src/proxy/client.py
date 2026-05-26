"""Async OpenAI-compatible provider client."""

import asyncio
import json
import logging
from typing import AsyncIterator, Any

import httpx

from .config import Settings

logger = logging.getLogger(__name__)

TIMEOUT = httpx.Timeout(connect=10.0, read=120.0, write=30.0, pool=5.0)


class ProviderError(Exception):
    def __init__(self, status_code: int, message: str):
        self.status_code = status_code
        self.message = message
        super().__init__(message)


class ProviderClient:
    def __init__(self, settings: Settings):
        self._settings = settings
        self._client = httpx.AsyncClient(
            base_url=settings.provider_base_url,
            headers={"Authorization": f"Bearer {settings.provider_api_key}"},
            timeout=TIMEOUT,
        )

    async def complete(self, payload: dict[str, Any]) -> dict[str, Any]:
        payload = {**payload, "stream": False}
        last_exception = None
        for attempt in range(1, self._settings.provider_max_retries + 1):
            try:
                resp = await self._client.post("/chat/completions", json=payload)
                if resp.status_code == 200:
                    return resp.json()
                if resp.status_code in (429,) or 500 <= resp.status_code < 600:
                    if attempt < self._settings.provider_max_retries:
                        wait = 2 ** attempt
                        logger.warning(
                            "Provider returned %d, retrying in %ds (attempt %d/%d)",
                            resp.status_code, wait, attempt, self._settings.provider_max_retries
                        )
                        await asyncio.sleep(wait)
                        continue
                    else:
                        raise ProviderError(resp.status_code, resp.text)
                else:
                    raise ProviderError(resp.status_code, resp.text)
            except httpx.TransportError as e:
                last_exception = e
                if attempt < self._settings.provider_max_retries:
                    wait = 2 ** attempt
                    logger.warning(
                        "Transport error on attempt %d/%d: %s, retrying in %ds",
                        attempt, self._settings.provider_max_retries, e, wait
                    )
                    await asyncio.sleep(wait)
                else:
                    raise ProviderError(0, str(e))
        # Should not reach here, but raise last exception if any
        if last_exception:
            raise ProviderError(0, str(last_exception))
        raise ProviderError(0, "Unexpected error")

    async def stream(self, payload: dict[str, Any]) -> AsyncIterator[dict[str, Any]]:
        payload = {**payload, "stream": True, "stream_options": {"include_usage": True}}
        last_exception = None
        for attempt in range(1, self._settings.provider_max_retries + 1):
            try:
                async with self._client.stream("POST", "/chat/completions", json=payload) as resp:
                    if resp.status_code == 200:
                        async for line in resp.aiter_lines():
                            line = line.strip()
                            if not line or not line.startswith("data:"):
                                continue
                            data = line[5:].strip()
                            if data == "[DONE]":
                                return
                            try:
                                yield json.loads(data)
                            except json.JSONDecodeError:
                                logger.warning("Unparseable SSE chunk: %s", data)
                        return  # stream completed
                    if resp.status_code in (429,) or 500 <= resp.status_code < 600:
                        if attempt < self._settings.provider_max_retries:
                            wait = 2 ** attempt
                            body = await resp.aread()
                            logger.warning(
                                "Provider returned %d, retrying in %ds (attempt %d/%d): %s",
                                resp.status_code, wait, attempt, self._settings.provider_max_retries, body.decode()
                            )
                            await asyncio.sleep(wait)
                            continue
                        else:
                            body = await resp.aread()
                            raise ProviderError(resp.status_code, body.decode())
                    else:
                        body = await resp.aread()
                        raise ProviderError(resp.status_code, body.decode())
            except httpx.TransportError as e:
                last_exception = e
                if attempt < self._settings.provider_max_retries:
                    wait = 2 ** attempt
                    logger.warning(
                        "Transport error on attempt %d/%d: %s, retrying in %ds",
                        attempt, self._settings.provider_max_retries, e, wait
                    )
                    await asyncio.sleep(wait)
                else:
                    raise ProviderError(0, str(e))
        # Should not reach here
        if last_exception:
            raise ProviderError(0, str(last_exception))
        raise ProviderError(0, "Unexpected error")

    async def aclose(self):
        await self._client.aclose()
