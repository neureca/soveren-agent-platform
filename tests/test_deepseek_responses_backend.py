import asyncio
import json
import time
from dataclasses import replace
from pathlib import Path
from typing import Literal

import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer

from soveren_agent_platform.agent.contracts import AgentEvent
from soveren_agent_platform.context import SQLitePlannerContextBuilder
from soveren_agent_platform.decisions import BaseDecision, DecisionRegistry
from soveren_agent_platform.llm import (
    ConversationScope,
    DeepSeekResponsesBackend,
    LlmRequest,
    ResponsesExecutionCheckpoint,
    ToolExecutionContext,
)
from soveren_agent_platform.llm.backends import _deepseek_http
from soveren_agent_platform.llm.backends._deepseek_http import DeepSeekTransportError
from soveren_agent_platform.runs import SQLiteRunStore
from soveren_agent_platform.runtime.failures import NonRetryableEventError
from soveren_agent_platform.runtime.planner import PlannerRuntime, PlannerRuntimeConfig
from soveren_agent_platform.sessions import DynamicToolRegistry, DynamicToolSpec, TenantBoundaryError
from soveren_agent_platform.storage.migrations import apply_platform_migrations
from soveren_agent_platform.storage.sqlite import open_sqlite

SCOPE = ConversationScope("trusted-tenant", "trusted-chat")
CONTEXT = ToolExecutionContext(SCOPE, "execution", "task")
SECRET = "synthetic-responses-key"
TOOL_SCHEMA = {"type": "object", "properties": {"value": {"type": "string"}}, "required": ["value"]}
OUTPUT_SCHEMA = {
    "type": "object",
    "properties": {"kind": {"const": "reply"}, "text": {"type": "string"}},
    "required": ["kind", "text"],
    "additionalProperties": False,
}


class Reply(BaseDecision):
    kind: Literal["reply"]
    text: str


class Prompts:
    def __init__(self, prompt="original prompt"):
        self.prompt = prompt

    def build_prompt(self, **_context):
        return self.prompt

    def build_system_prompt(self, **_context):
        return "trusted instructions"


class MemoryJournal:
    run_id = "test-run"

    def __init__(self):
        self.value = None
        self.fail_result_write = False

    async def load(self):
        pytest.fail("DeepSeek must use the Responses journal port")

    async def save(self, checkpoint):
        pytest.fail("DeepSeek must use the Responses journal port")

    async def load_responses(self):
        return ResponsesExecutionCheckpoint.from_json(json.loads(self.value)) if self.value else None

    async def save_responses(self, checkpoint):
        if self.fail_result_write and checkpoint.items[-1]["type"] == "function_call_output":
            raise OSError("synthetic journal failure after tool effect")
        self.value = json.dumps(checkpoint.to_json())


def _request(**updates):
    return replace(LlmRequest("user prompt", "system", Path("/work"), Path("/home"), "deepseek-flash",
                              conversation_scope=SCOPE), **updates)


def _call(call_id, name, value):
    return {"type": "function_call", "id": f"item-{call_id}", "call_id": call_id, "name": name,
            "arguments": json.dumps({"value": value}), "status": "completed"}


def _message(text):
    return {"type": "message", "role": "assistant", "status": "completed",
            "content": [{"type": "output_text", "text": text}]}


async def _completed(request, output):
    stream = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
    await stream.prepare(request)
    await stream.write(b": keepalive\r\n\r\n")
    completed = {"type": "response.completed", "sequence_number": 1, "response": {
        "id": "synthetic-id", "status": "completed", "output": output,
        "usage": {"input_tokens": 5, "output_tokens": 2},
    }}
    # Intentionally fragment the SSE frame across transport writes.
    await stream.write(b"event: response.completed\r\ndata: ")
    await stream.write(json.dumps(completed).encode() + b"\r\n\r\n")
    return stream


def _upstream(handler):
    app = web.Application()
    app.router.add_post("/responses", handler)
    return TestServer(app)


def _point_to(monkeypatch, server):
    monkeypatch.setattr(_deepseek_http, "RESPONSES_URL", str(server.make_url("/responses")))


def test_sqlite_planner_resumes_stateless_rounds_without_repeating_tools(tmp_path, monkeypatch):
    db = tmp_path / "platform.db"
    conn = open_sqlite(db)
    apply_platform_migrations(conn)
    sent = []
    executed = []
    reasoning = {"type": "reasoning", "id": "thinking", "summary": [],
                 "content": [{"type": "reasoning_text", "text": "carry this through the tool round"}]}

    def factory(scope):
        assert scope == SCOPE
        registry = DynamicToolRegistry()

        def handle(call):
            assert call.execution_context == CONTEXT
            assert call.namespace == "data"
            row = conn.execute("SELECT llm_checkpoint_json FROM agent_runs").fetchone()
            progress = json.loads(row[0])
            assert progress["active_call_id"] == call.call_id
            if call.call_id == "two":
                assert progress["items"][-1] == {
                    "type": "function_call_output", "call_id": "one", "output": "result: first",
                }
            executed.append((call.call_id, call.arguments["value"]))
            return f"result: {call.arguments['value']}"

        registry.register(DynamicToolSpec("read", "Read a fixture", TOOL_SCHEMA, namespace="data"), handle)
        registry.register(DynamicToolSpec("restricted", "Restricted fixture", TOOL_SCHEMA),
                          lambda _: pytest.fail("handler outside the allowlist executed"))
        return registry

    async def handler(request):
        assert request.headers["Authorization"] == f"Bearer {SECRET}"
        body = await request.json()
        sent.append(body)
        tool_name = body["tools"][0]["name"]
        assert len(body["tools"]) == 1
        assert body["model"] == "deepseek-flash"
        assert body["reasoning"] == {"effort": "low"}
        assert body["instructions"] == "trusted instructions"
        assert "previous_response_id" not in body and "store" not in body
        assert "trusted-tenant" not in json.dumps(body)
        assert body["text"]["format"]["schema"] == OUTPUT_SCHEMA
        assert body["text"]["format"]["strict"] is True
        if len(sent) == 1:
            return await _completed(request, [reasoning, _call("one", tool_name, "first"),
                                              _call("two", tool_name, "second")])
        assert body["input"][0]["content"] == "original prompt"
        assert body["input"][1] == reasoning
        assert [item["call_id"] for item in body["input"][2:6]] == ["one", "two", "one", "two"]
        assert [item["output"] for item in body["input"][4:6]] == ["result: first", "result: second"]
        if len(sent) == 2:
            return web.Response(status=503, text=SECRET)
        if len(sent) == 3:
            assert body == sent[1]
            return await _completed(request, [_call("three", tool_name, "third"),
                                              _call("denied", "restricted", "never")])
        assert body["input"][-1] == {"type": "function_call_output", "call_id": "denied",
                                     "output": "Tool is not allowed for this execution."}
        return await _completed(request, [_message('{"kind":"reply","text":"done"}')])

    async def scenario():
        event = AgentEvent(id="event", tenant_id=SCOPE.tenant_id, recipient="agent",
                           message_type="TelegramMessageReceived", payload={"source_id": SCOPE.source_id})
        config = PlannerRuntimeConfig("deepseek-flash", "v1", tmp_path, tmp_path, execution_context=CONTEXT,
                                      dynamic_tool_allowlist=(("data", "read"),), output_schema=OUTPUT_SCHEMA)
        parser = DecisionRegistry()
        parser.register("reply", Reply)
        async with _upstream(handler) as server:
            _point_to(monkeypatch, server)
            async with await SQLiteRunStore.open(db) as runs, await SQLitePlannerContextBuilder.open(db) as builder:
                backend = DeepSeekResponsesBackend(SECRET, factory, {"type": "integer"})
                runtime = PlannerRuntime(runs, builder, backend)
                with pytest.raises(DeepSeekTransportError, match="503") as caught:
                    await runtime.run_turn(event=event, prompt_builder=Prompts(), decision_parser=parser, config=config)
                assert SECRET not in str(caught.value)
                failed = conn.execute("SELECT id, status, llm_checkpoint_json FROM agent_runs").fetchone()
                assert failed["status"] == "failed"
                first = json.loads(failed["llm_checkpoint_json"])
                assert first["kind"] == "deepseek_responses"
                assert first["active_call_id"] is None
                assert [item["call_id"] for item in first["items"][-2:]] == ["one", "two"]
                runtime = replace(runtime, llm_backend=replace(backend))
                result = await runtime.run_turn(event=event, prompt_builder=Prompts("changed context"),
                                                decision_parser=parser, config=config)
                assert result.run_id == failed["id"]
                assert result.decision.text == "done"
                final = conn.execute("SELECT * FROM agent_runs").fetchone()
                assert final["status"] == "completed"
                state = json.loads(final["llm_checkpoint_json"])
                assert state["deadline_at"] == first["deadline_at"]
                assert (state["input_tokens"], state["output_tokens"]) == (15, 6)
                assert SECRET not in final["llm_checkpoint_json"]
        assert executed == [("one", "first"), ("two", "second"), ("three", "third")]
        assert len(sent) == 4

    try:
        asyncio.run(scenario())
    finally:
        conn.close()


def test_uncertain_tool_effect_is_not_replayed_after_result_write_fails(monkeypatch):
    journal = MemoryJournal()
    journal.fail_result_write = True
    calls = []
    registry = DynamicToolRegistry()
    registry.register(DynamicToolSpec("read", "Read", TOOL_SCHEMA), lambda call: calls.append(call) or "ok")

    async def handler(request):
        return await _completed(request, [_call("one", "read", "first")])

    async def scenario():
        async with _upstream(handler) as server:
            _point_to(monkeypatch, server)
            backend = DeepSeekResponsesBackend(SECRET, lambda _: registry)
            request = _request(journal=journal, execution_context=CONTEXT, dynamic_tool_allowlist=((None, "read"),))
            with pytest.raises(OSError, match="journal failure"):
                await backend.run(request)
            assert (await journal.load_responses()).active_call_id == "one"
            journal.fail_result_write = False
            with pytest.raises(NonRetryableEventError, match="outcome is uncertain"):
                await replace(backend).run(request)
        assert len(calls) == 1

    asyncio.run(scenario())


@pytest.mark.parametrize("foreign", ["context", "registry", "missing-scope", "no-journal"])
def test_trusted_scope_and_journal_are_checked_before_http(foreign):
    registry = DynamicToolRegistry()
    registry.register(DynamicToolSpec("read", "Read", TOOL_SCHEMA), lambda _: pytest.fail("unexpected call"))
    request = _request(journal=MemoryJournal(), execution_context=CONTEXT, dynamic_tool_allowlist=((None, "read"),))
    other = ConversationScope(SCOPE.tenant_id, "other-chat")
    if foreign == "context":
        request.execution_context = ToolExecutionContext(other, "execution")
    elif foreign == "registry":
        registry.bind_conversation(tenant_id=other.tenant_id, source_id=other.source_id)
    elif foreign == "missing-scope":
        request.conversation_scope = None
    else:
        request.journal = None
    error_type = NonRetryableEventError if foreign == "no-journal" else TenantBoundaryError
    with pytest.raises(error_type):
        asyncio.run(DeepSeekResponsesBackend(SECRET, lambda _: registry).run(request))


@pytest.mark.parametrize("reason", ["round limit", "tool-call limit", "duplicate", "JSON Schema", "valid JSON"])
def test_budgets_and_malformed_outcomes_fail_before_unapproved_effects(monkeypatch, reason):
    registry = DynamicToolRegistry()
    registry.register(DynamicToolSpec("read", "Read", TOOL_SCHEMA), lambda _: pytest.fail("unexpected tool effect"))
    output = {
        "round limit": [_call("one", "read", "value")],
        "tool-call limit": [_call("one", "read", "value"), _call("two", "read", "value")],
        "duplicate": [_call("one", "read", "value"), _call("one", "read", "value")],
        "JSON Schema": [_message('{"kind":"reply","text":false}')],
        "valid JSON": [_message('{"kind":"reply","text":"yes","text":"duplicate"}')],
    }[reason]

    async def handler(request):
        return await _completed(request, output)

    async def scenario():
        async with _upstream(handler) as server:
            _point_to(monkeypatch, server)
            backend = DeepSeekResponsesBackend(SECRET, lambda _: registry, OUTPUT_SCHEMA,
                                               max_rounds=1 if reason == "round limit" else 2, max_tool_calls=1)
            with pytest.raises(NonRetryableEventError, match=reason):
                await backend.run(_request(journal=MemoryJournal(), execution_context=CONTEXT,
                                           dynamic_tool_allowlist=((None, "read"),)))

    asyncio.run(scenario())


def test_heartbeat_does_not_extend_idle_budget_or_retry_deadline(monkeypatch):
    journal = MemoryJournal()
    requests = 0

    async def handler(request):
        nonlocal requests
        requests += 1
        stream = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
        await stream.prepare(request)
        for _ in range(30):
            try:
                await stream.write(b": heartbeat\n\n")
            except ConnectionResetError:
                break
            await asyncio.sleep(0.02)
        return stream

    async def scenario():
        async with _upstream(handler) as server:
            _point_to(monkeypatch, server)
            request = _request(journal=journal, timeout_s=2, idle_timeout_s=0.15, total_timeout_s=2)
            backend = DeepSeekResponsesBackend(SECRET)
            with pytest.raises(DeepSeekTransportError, match="idle timeout"):
                await backend.run(request)
            value = await journal.load_responses()
            await journal.save_responses(replace(value, deadline_at=time.time() - 1))
            with pytest.raises(NonRetryableEventError, match="deadline exhausted"):
                await backend.run(request)
        assert requests == 1

    asyncio.run(scenario())


def test_cancellation_during_tool_is_terminal(monkeypatch):
    journal = MemoryJournal()
    started = asyncio.Event()
    registry = DynamicToolRegistry()

    async def handle(_call):
        started.set()
        await asyncio.Event().wait()

    registry.register(DynamicToolSpec("read", "Read", TOOL_SCHEMA), handle)

    async def handler(request):
        return await _completed(request, [_call("one", "read", "value")])

    async def scenario():
        async with _upstream(handler) as server:
            _point_to(monkeypatch, server)
            backend = DeepSeekResponsesBackend(SECRET, lambda _: registry)
            request = _request(journal=journal, execution_context=CONTEXT, dynamic_tool_allowlist=((None, "read"),))
            task = asyncio.create_task(backend.run(request))
            await asyncio.wait_for(started.wait(), 2)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert (await journal.load_responses()).cancelled
            with pytest.raises(NonRetryableEventError, match="cancelled"):
                await backend.run(request)

    asyncio.run(scenario())


@pytest.mark.parametrize("status,error_type", [(302, NonRetryableEventError), (401, NonRetryableEventError),
                                             (429, DeepSeekTransportError), (503, DeepSeekTransportError)])
def test_http_errors_are_classified_without_following_redirects_or_leaking_body(monkeypatch, status, error_type):
    requests = 0

    async def handler(request):
        nonlocal requests
        requests += 1
        if request.method != "POST" or requests > 1:
            pytest.fail("redirect followed")
        return web.Response(status=status, headers={"Location": "/responses"}, text=SECRET)

    async def scenario():
        async with _upstream(handler) as server:
            _point_to(monkeypatch, server)
            backend = DeepSeekResponsesBackend(SECRET)
            with pytest.raises(error_type, match=f"HTTP {status}") as caught:
                await backend.run(_request())
            assert SECRET not in str(caught.value)
        assert requests == 1

    asyncio.run(scenario())


def test_completed_checkpoint_replays_default_schema_result_after_deadline(monkeypatch):
    journal = MemoryJournal()
    requests = 0

    async def handler(request):
        nonlocal requests
        requests += 1
        body = await request.json()
        assert body["tools"] == [] and body["tool_choice"] == "none"
        assert body["text"]["format"]["schema"] == OUTPUT_SCHEMA
        return await _completed(request, [_message('{"kind":"reply","text":"saved"}')])

    async def scenario():
        backend = DeepSeekResponsesBackend(SECRET, output_schema=OUTPUT_SCHEMA)
        request = _request(journal=journal)
        async with _upstream(handler) as server:
            _point_to(monkeypatch, server)
            first = await backend.run(request)
            saved = await journal.load_responses()
            await journal.save_responses(replace(saved, deadline_at=time.time() - 1))
            replayed = await backend.run(request)
            assert first.text == replayed.text
            assert first.session_id == replayed.session_id == journal.run_id
        assert requests == 1

    asyncio.run(scenario())
