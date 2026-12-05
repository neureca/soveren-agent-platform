"""Bounded SSE transport for the fixed DeepSeek Responses endpoint."""

from __future__ import annotations

import asyncio
import json
from typing import Final

import aiohttp

from soveren_agent_platform.json_types import JsonObject, require_json_object
from soveren_agent_platform.runtime.failures import NonRetryableEventError

RESPONSES_URL: Final = "https://api.deepseek.com/responses"
MAX_REQUEST_BYTES: Final = 8 * 1024 * 1024
MAX_STREAM_BYTES: Final = 8 * 1024 * 1024

_PROGRESS_EVENTS = frozenset({
    "response.output_item.added", "response.output_item.done",
    "response.content_part.added", "response.content_part.done",
    "response.output_text.delta", "response.output_text.done",
    "response.reasoning_text.delta", "response.reasoning_text.done",
    "response.function_call_arguments.delta", "response.function_call_arguments.done",
})


class DeepSeekTransportError(RuntimeError):
    """A failed provider exchange that may be retried within the execution deadline."""


def encode_request(payload: JsonObject) -> bytes:
    try:
        body = json.dumps(payload, separators=(",", ":"), allow_nan=False).encode()
    except (TypeError, ValueError, RecursionError) as exc:
        raise NonRetryableEventError("invalid DeepSeek request JSON") from exc
    if len(body) > MAX_REQUEST_BYTES:
        raise NonRetryableEventError("DeepSeek Responses request exceeded the byte limit")
    return body


async def post_response(
    client: aiohttp.ClientSession,
    *,
    api_key: str,
    body: bytes,
    timeout_s: float,
    idle_s: float,
) -> JsonObject:
    try:
        async with asyncio.timeout(timeout_s), client.post(
            RESPONSES_URL,
            data=body,
            headers={"Authorization": f"Bearer {api_key}", "Content-Type": "application/json",
                     "Accept": "text/event-stream", "Accept-Encoding": "identity"},
            allow_redirects=False,
        ) as response:
            status = response.status
            if status != 200:
                error = DeepSeekTransportError if status in {408, 429} or status >= 500 else NonRetryableEventError
                raise error(f"DeepSeek Responses returned HTTP {status}")
            if (
                response.content_type != "text/event-stream"
                or response.headers.get("Content-Encoding", "identity") != "identity"
            ):
                raise NonRetryableEventError("DeepSeek Responses returned an unexpected stream encoding")
            return await _read_stream(response.content, idle_s=idle_s)
    except TimeoutError:
        raise DeepSeekTransportError("DeepSeek Responses transport or stream idle timeout") from None
    except aiohttp.ClientError:
        raise DeepSeekTransportError("DeepSeek Responses transport failed") from None


async def _read_stream(stream: aiohttp.StreamReader, *, idle_s: float) -> JsonObject:
    clock = asyncio.get_running_loop().time
    size = 0
    data: list[bytes] = []
    async with asyncio.timeout(idle_s) as idle:
        while True:
            try:
                line = await stream.readline()
            except ValueError:
                raise NonRetryableEventError("DeepSeek Responses SSE line exceeded the byte limit") from None
            if not line:
                raise DeepSeekTransportError("DeepSeek Responses stream ended before completion")
            size += len(line)
            if size > MAX_STREAM_BYTES:
                raise NonRetryableEventError("DeepSeek Responses stream exceeded the byte limit")
            line = line.rstrip(b"\r\n")
            if line.startswith(b"data:"):
                data.append(line[5:].removeprefix(b" "))
            if line or not data:
                continue
            event = _parse_event(b"\n".join(data))
            data.clear()
            kind = event.get("type")
            if kind == "response.completed":
                response = event.get("response")
                if not isinstance(response, dict) or response.get("status") != "completed":
                    raise NonRetryableEventError("invalid DeepSeek Responses completion event")
                return response
            if kind == "response.incomplete":
                raise NonRetryableEventError("DeepSeek Responses generation was incomplete")
            if kind in ("response.failed", "error"):
                response = event.get("response")
                error = response.get("error") if isinstance(response, dict) else event
                if isinstance(error, dict) and error.get("code") in ("server_error", "rate_limit_exceeded"):
                    raise DeepSeekTransportError("DeepSeek Responses generation failed transiently")
                raise NonRetryableEventError("DeepSeek Responses generation failed")
            if isinstance(kind, str) and kind in _PROGRESS_EVENTS:
                idle.reschedule(clock() + idle_s)


def _parse_event(data: bytes) -> JsonObject:
    try:
        return require_json_object(json.loads(data), label="Responses SSE event")
    except (TypeError, ValueError, RecursionError):
        raise NonRetryableEventError("invalid DeepSeek Responses SSE event") from None
