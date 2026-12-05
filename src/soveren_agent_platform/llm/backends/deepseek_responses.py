"""Direct, journaled function calling over the DeepSeek Responses API."""

from __future__ import annotations

import asyncio
import json
import re
import time
import uuid
from dataclasses import dataclass, field, replace
from math import isfinite
from typing import ClassVar, Literal

import aiohttp
from jsonschema import Draft202012Validator
from jsonschema.exceptions import SchemaError
from referencing import Registry
from referencing.exceptions import Unresolvable

from soveren_agent_platform.conversation import ConversationScope
from soveren_agent_platform.execution import DynamicToolAllowlist, ToolExecutionContext, validate_dynamic_tool_allowlist
from soveren_agent_platform.json_types import JsonObject, JsonValue, require_json_object
from soveren_agent_platform.llm.backends._deepseek_http import MAX_STREAM_BYTES, encode_request, post_response
from soveren_agent_platform.llm.checkpoint import (
    LlmCheckpointBinding,
    ResponsesExecutionCheckpoint,
    ResponsesExecutionJournal,
)
from soveren_agent_platform.llm.contracts import ConversationToolRegistryFactory, LlmRequest, LlmResponse
from soveren_agent_platform.runtime.failures import NonRetryableEventError
from soveren_agent_platform.sessions.backend import TenantBoundaryError
from soveren_agent_platform.sessions.backends.codex_tools import DynamicToolRegistry

_MODEL = "deepseek-flash"
_MAX_TOOL_RESULT_BYTES = 1024 * 1024


@dataclass(frozen=True, slots=True)
class DeepSeekResponsesBackend:
    """Execute one planner request using trusted, explicitly allowed host tools."""

    api_key: str = field(repr=False)
    tool_registry_factory: ConversationToolRegistryFactory | None = None
    output_schema: JsonObject | None = None
    reasoning_effort: Literal["low", "high", "max"] = "low"
    max_rounds: int = 16
    max_tool_calls: int = 64
    max_output_tokens: int = 8192

    name: ClassVar[str] = "deepseek_responses"
    version: ClassVar[str] = "responses-v1"

    def __post_init__(self) -> None:
        key = self.api_key.strip()
        if not key or len(key) > 16384 or any(not 33 <= ord(char) <= 126 for char in key):
            raise ValueError("invalid DeepSeek API key")
        object.__setattr__(self, "api_key", key)
        if self.reasoning_effort not in {"low", "high", "max"}:
            raise ValueError("invalid DeepSeek reasoning effort")
        for field_name in ("max_rounds", "max_tool_calls", "max_output_tokens"):
            value = getattr(self, field_name)
            if type(value) is not int or value <= 0:
                raise ValueError(f"{field_name} must be a positive integer")

    async def run(self, request: LlmRequest) -> LlmResponse:
        started = time.monotonic()
        scope = request.conversation_scope
        context = request.execution_context
        if not isinstance(scope, ConversationScope) or (context is not None and context.scope != scope):
            raise TenantBoundaryError("DeepSeek requires matching trusted conversation and execution scopes")
        if request.model != _MODEL:
            raise NonRetryableEventError("DeepSeek Responses requires model deepseek-flash")
        if request.resume or request.session_id is not None:
            raise NonRetryableEventError("DeepSeek Responses resumes only through the execution journal")
        allowlist = validate_dynamic_tool_allowlist(request.dynamic_tool_allowlist) or ()
        journal = request.journal
        if journal is not None and not isinstance(journal, ResponsesExecutionJournal):
            raise NonRetryableEventError("DeepSeek requires a Responses-capable execution journal")
        if allowlist and (context is None or journal is None):
            raise NonRetryableEventError("DeepSeek tools require a trusted execution context and journal")
        timeout_s = _seconds(request.timeout_s)
        idle_s = _seconds(request.idle_timeout_s if request.idle_timeout_s is not None else timeout_s)
        total_s = _seconds(request.total_timeout_s if request.total_timeout_s is not None else timeout_s)
        deadline_at = time.time() + total_s
        prompt, instructions = request.prompt, request.system_prompt
        schema = request.output_schema if request.output_schema is not None else self.output_schema
        binding = LlmCheckpointBinding.for_request(
            run_id=journal.run_id if journal is not None else str(uuid.uuid4()),
            backend_kind=self.name,
            model=_MODEL,
            cwd=str(request.cwd),
            env_home=str(request.env_home),
            conversation_scope=scope,
            execution_context=context,
            dynamic_tool_allowlist=allowlist,
            output_schema=schema,
        )
        checkpoint: ResponsesExecutionCheckpoint | None = None

        async def save(value: ResponsesExecutionCheckpoint) -> None:
            nonlocal checkpoint
            checkpoint = value
            if journal is not None:
                await journal.save_responses(value)

        deadline = asyncio.timeout(total_s)
        try:
            async with deadline:
                loaded = await journal.load_responses() if journal is not None else None
                if loaded is not None:
                    if not isinstance(loaded, ResponsesExecutionCheckpoint) or loaded.binding != binding:
                        raise NonRetryableEventError("persisted DeepSeek checkpoint does not match execution binding")
                    checkpoint = loaded
                    if loaded.cancelled:
                        raise NonRetryableEventError("DeepSeek execution was cancelled")
                    if loaded.final_text is not None:
                        return _result(loaded, started)
                    if loaded.active_call_id is not None:
                        raise NonRetryableEventError("DeepSeek tool outcome is uncertain; the tool cannot be replayed")
                    deadline_at = loaded.deadline_at
                    remaining = deadline_at - time.time()
                    if remaining <= 0:
                        raise NonRetryableEventError("DeepSeek execution deadline exhausted")
                    deadline.reschedule(asyncio.get_running_loop().time() + remaining)

                schema = binding.output_schema
                validator = _validator(schema) if schema is not None else None
                registry, tools = self._tool_specs(scope, allowlist)
                if checkpoint is None:
                    initial = ResponsesExecutionCheckpoint(
                        binding=binding, deadline_at=deadline_at, instructions=instructions,
                        reasoning_effort=self.reasoning_effort, tools=tools,
                        items=({"type": "message", "role": "user", "content": prompt},),
                    )
                    encode_request(self._payload(initial))
                    await save(initial)
                elif checkpoint.tools != tools or checkpoint.reasoning_effort != self.reasoning_effort:
                    raise NonRetryableEventError("DeepSeek execution tool declarations or reasoning settings changed")

                async with aiohttp.ClientSession(
                    timeout=aiohttp.ClientTimeout(total=None, sock_read=idle_s),
                    read_bufsize=MAX_STREAM_BYTES,
                    auto_decompress=False,
                    trust_env=False,
                ) as client:
                    while True:
                        assert checkpoint is not None
                        _ensure_deadline(checkpoint)
                        if checkpoint.rounds >= self.max_rounds:
                            raise NonRetryableEventError("DeepSeek Responses round limit exhausted")
                        body = encode_request(self._payload(checkpoint))
                        pending, seen_ids = _tool_progress(checkpoint.items)
                        if pending:
                            if len(seen_ids) > self.max_tool_calls:
                                raise NonRetryableEventError("DeepSeek Responses tool-call limit exhausted")
                            tool_call = pending[0]
                            call_id = _call_id(tool_call)
                            await save(replace(checkpoint, active_call_id=call_id))
                            _ensure_deadline(checkpoint)
                            try:
                                async with asyncio.timeout(min(idle_s, timeout_s)):
                                    output = await _dispatch_tool(registry, tool_call, context, checkpoint)
                            except TimeoutError as exc:
                                raise NonRetryableEventError("DeepSeek tool timed out after admission") from exc
                            await save(replace(checkpoint, items=(*checkpoint.items, output), active_call_id=None))
                            continue

                        response = await post_response(
                            client, api_key=self.api_key, body=body, timeout_s=timeout_s, idle_s=idle_s,
                        )
                        items, has_calls = _response_items(response, seen_ids, self.max_tool_calls)
                        progress = replace(
                            checkpoint, items=(*checkpoint.items, *items), rounds=checkpoint.rounds + 1,
                            input_tokens=_add_usage(checkpoint.input_tokens, response, "input_tokens"),
                            output_tokens=_add_usage(checkpoint.output_tokens, response, "output_tokens"),
                        )
                        if has_calls:
                            await save(progress)
                            continue
                        text = _final_text(items, validator)
                        completed = replace(progress, final_text=text)
                        await save(completed)
                        return _result(completed, started)
        except TimeoutError as exc:
            if deadline.expired():
                raise NonRetryableEventError("DeepSeek execution deadline exhausted") from exc
            raise
        except asyncio.CancelledError as exc:
            if journal is not None and checkpoint is not None and checkpoint.final_text is None:
                try:
                    async with asyncio.timeout(2):
                        await journal.save_responses(replace(checkpoint, cancelled=True))
                except Exception as persist_error:
                    exc.add_note(f"DeepSeek cancellation checkpoint write failed: {type(persist_error).__name__}")
            raise

    def _tool_specs(
        self, scope: ConversationScope, allowlist: DynamicToolAllowlist,
    ) -> tuple[DynamicToolRegistry | None, tuple[JsonObject, ...]]:
        if not allowlist:
            return None, ()
        factory = self.tool_registry_factory
        registry = factory(scope) if factory is not None else None
        if not isinstance(registry, DynamicToolRegistry):
            raise NonRetryableEventError("DeepSeek tool allowlist requires a registry")
        if registry.conversation is not None and registry.conversation != (scope.tenant_id, scope.source_id):
            raise TenantBoundaryError("DeepSeek tool registry belongs to a different conversation")
        registry.bind_conversation(tenant_id=scope.tenant_id, source_id=scope.source_id)
        try:
            specs = registry.app_server_specs(allowlist=allowlist, flat_functions=True)
            tools: list[JsonObject] = []
            for spec in specs:
                name = spec["name"]
                if not isinstance(name, str) or not re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", name):
                    raise ValueError("invalid Responses function name")
                parameters = require_json_object(spec["inputSchema"], label="DeepSeek function parameters")
                _validator(parameters)
                tools.append({
                    "type": "function", "name": name, "description": spec["description"], "parameters": parameters,
                })
        except (TypeError, ValueError):
            raise NonRetryableEventError("invalid DeepSeek tool declarations") from None
        return registry, tuple(tools)

    def _payload(self, checkpoint: ResponsesExecutionCheckpoint) -> JsonObject:
        payload: JsonObject = {
            "model": checkpoint.binding.model,
            "instructions": checkpoint.instructions,
            "input": list(checkpoint.items),
            "tools": list(checkpoint.tools),
            "tool_choice": "auto" if checkpoint.tools else "none",
            "reasoning": {"effort": checkpoint.reasoning_effort},
            "max_output_tokens": self.max_output_tokens,
            "stream": True,
        }
        if checkpoint.binding.output_schema is not None:
            payload["text"] = {"format": {
                "type": "json_schema", "name": "soveren_output", "strict": True,
                "schema": checkpoint.binding.output_schema,
            }}
        return payload


def _seconds(value: float) -> float:
    if type(value) not in {float, int} or not isfinite(value) or value <= 0:
        raise ValueError("DeepSeek timeouts must be finite positive numbers")
    return value


def _ensure_deadline(checkpoint: ResponsesExecutionCheckpoint) -> None:
    if time.time() >= checkpoint.deadline_at:
        raise NonRetryableEventError("DeepSeek execution deadline exhausted")


def _validator(schema: JsonObject) -> Draft202012Validator:
    try:
        Draft202012Validator.check_schema(schema)
    except SchemaError:
        raise NonRetryableEventError("invalid DeepSeek JSON Schema") from None
    return Draft202012Validator(schema, registry=Registry())


def _matches_schema(validator: Draft202012Validator, value: JsonValue) -> bool:
    try:
        return validator.is_valid(value)
    except (Unresolvable, RecursionError):
        raise NonRetryableEventError("DeepSeek JSON Schema contains an unresolved or recursive reference") from None


def _unique_object(pairs: list[tuple[str, JsonValue]]) -> JsonObject:
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("duplicate JSON property")
    return result


def _call_id(item: JsonObject) -> str:
    value = item.get("call_id")
    if not isinstance(value, str) or not value.strip() or len(value) > 256:
        raise NonRetryableEventError("invalid DeepSeek function call ID")
    return value


def _tool_progress(items: tuple[JsonObject, ...]) -> tuple[list[JsonObject], set[str]]:
    pending: dict[str, JsonObject] = {}
    seen: set[str] = set()
    for item in items:
        kind = item.get("type")
        if kind == "function_call":
            call_id = _call_id(item)
            if call_id in seen:
                raise NonRetryableEventError("duplicate DeepSeek function call ID")
            seen.add(call_id)
            pending[call_id] = item
        elif kind == "function_call_output":
            if pending.pop(_call_id(item), None) is None:
                raise NonRetryableEventError("DeepSeek tool result has no pending call")
    return list(pending.values()), seen


def _response_items(
    response: JsonObject, seen: set[str], max_tool_calls: int,
) -> tuple[tuple[JsonObject, ...], bool]:
    output = response.get("output")
    if not isinstance(output, list) or not output:
        raise NonRetryableEventError("DeepSeek completed without output items")
    items: list[JsonObject] = []
    has_calls = False
    for item in output:
        if not isinstance(item, dict) or item.get("type") not in ("reasoning", "message", "function_call"):
            raise NonRetryableEventError("unsupported DeepSeek Responses output item")
        items.append(item)
        if item.get("type") == "function_call":
            call_id = _call_id(item)
            if call_id in seen:
                raise NonRetryableEventError("duplicate DeepSeek function call ID")
            if item.get("status", "completed") != "completed":
                raise NonRetryableEventError("DeepSeek returned an unfinished function call")
            seen.add(call_id)
            has_calls = True
    if len(seen) > max_tool_calls:
        raise NonRetryableEventError("DeepSeek Responses tool-call limit exhausted")
    return tuple(items), has_calls


async def _dispatch_tool(
    registry: DynamicToolRegistry | None, item: JsonObject, context: ToolExecutionContext | None,
    checkpoint: ResponsesExecutionCheckpoint,
) -> JsonObject:
    call_id = _call_id(item)
    name = item.get("name")
    declaration = next((tool for tool in checkpoint.tools if tool["name"] == name), None)
    if registry is None or declaration is None:
        return _function_output(call_id, "Tool is not allowed for this execution.")
    raw = item.get("arguments")
    try:
        if not isinstance(raw, str):
            raise ValueError
        arguments = require_json_object(
            json.loads(raw, object_pairs_hook=_unique_object), label="DeepSeek tool arguments",
        )
    except (TypeError, ValueError, RecursionError):
        return _function_output(call_id, "Tool arguments must be a JSON object.")
    parameters = declaration["parameters"]
    assert isinstance(parameters, dict)
    if not _matches_schema(Draft202012Validator(parameters, registry=Registry()), arguments):
        return _function_output(call_id, "Tool arguments did not match the declared schema.")
    result = await registry.call(
        {"tool": name, "callId": call_id, "threadId": checkpoint.binding.run_id,
         "turnId": str(checkpoint.rounds), "arguments": arguments},
        execution_context=context,
        allowlist=checkpoint.binding.dynamic_tool_allowlist,
        flat_functions=True,
    )
    parts: list[JsonValue] = [] if result["success"] else [{"type": "input_text", "text": "Tool failed."}]
    for part in result["contentItems"]:
        if part.get("type") == "inputText" and isinstance(part.get("text"), str):
            parts.append({"type": "input_text", "text": part["text"]})
        elif part.get("type") == "inputImage" and isinstance(part.get("imageUrl"), str):
            parts.append({"type": "input_image", "image_url": part["imageUrl"]})
        else:
            raise NonRetryableEventError("DeepSeek tool produced an unsupported content item")
    text_parts = [part["text"] for part in parts if isinstance(part, dict) and part.get("type") == "input_text"]
    output = _function_output(call_id, "\n".join(str(part) for part in text_parts)
                              if len(text_parts) == len(parts) else parts)
    if len(encode_request(output)) > _MAX_TOOL_RESULT_BYTES:
        raise NonRetryableEventError("DeepSeek tool result exceeded the byte limit")
    return output


def _function_output(call_id: str, value: JsonValue) -> JsonObject:
    return {"type": "function_call_output", "call_id": call_id, "output": value}


def _final_text(items: tuple[JsonObject, ...], validator: Draft202012Validator | None) -> str:
    parts: list[str] = []
    for item in items:
        content = item.get("content")
        if item.get("type") == "message" and item.get("role") == "assistant" and isinstance(content, list):
            for part in content:
                if isinstance(part, dict) and part.get("type") == "output_text" and isinstance(part.get("text"), str):
                    parts.append(str(part["text"]))
    text = "".join(parts).strip()
    if not text:
        raise NonRetryableEventError("DeepSeek Responses returned no final text")
    if validator is not None:
        try:
            value = require_json_object(
                {"output": json.loads(text, object_pairs_hook=_unique_object)}, label="DeepSeek final JSON",
            )["output"]
            if not _matches_schema(validator, value):
                raise NonRetryableEventError("DeepSeek final output did not match the JSON Schema")
        except (TypeError, ValueError, RecursionError):
            raise NonRetryableEventError("DeepSeek final output was not valid JSON") from None
    return text


def _add_usage(total: int | None, response: JsonObject, key: str) -> int | None:
    usage = response.get("usage")
    count = usage.get(key) if isinstance(usage, dict) else None
    if total is None or not isinstance(count, int) or isinstance(count, bool) or count < 0:
        return None
    return total + count


def _result(checkpoint: ResponsesExecutionCheckpoint, started: float) -> LlmResponse:
    assert checkpoint.final_text is not None
    return LlmResponse(
        text=checkpoint.final_text,
        session_id=checkpoint.binding.run_id,
        input_tokens=checkpoint.input_tokens,
        output_tokens=checkpoint.output_tokens,
        duration_ms=int((time.monotonic() - started) * 1000),
    )
