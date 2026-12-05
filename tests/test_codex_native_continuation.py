"""Pinned native protocol proof with synthetic code and a loopback Responses provider."""

from __future__ import annotations

import asyncio
import json
import os
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

from soveren_agent_platform.conversation import ConversationScope
from soveren_agent_platform.execution import ToolExecutionContext
from soveren_agent_platform.sandbox import CredentialBrokerCapability, SandboxHandle
from soveren_agent_platform.sessions import (
    CodexAppServerBackend,
    CodexCredentialProvisioning,
    CodexDeepSeekCredentials,
    DynamicToolRegistry,
    DynamicToolResult,
    DynamicToolSpec,
    OpenSpec,
)


def _events(output, response_id, model="continuation-probe"):
    for index, item in enumerate(output):
        if item["type"] == "reasoning":
            yield {"type": "response.output_item.added", "output_index": index,
                   "item": {**item, "content": []}}
            yield {"type": "response.reasoning_text.delta", "item_id": item["id"],
                   "output_index": index, "content_index": 0, "delta": item["content"][0]["text"]}
        elif item["type"] == "function_call":
            initial = {**item, "arguments": "", "status": "in_progress"}
            yield {"type": "response.output_item.added", "output_index": index, "item": initial}
            yield {"type": "response.function_call_arguments.delta", "item_id": item["id"],
                   "output_index": index, "delta": item["arguments"]}
            yield {"type": "response.function_call_arguments.done", "item_id": item["id"],
                   "output_index": index, "arguments": item["arguments"]}
        else:
            initial = {**item, "content": [], "status": "in_progress"}
            yield {"type": "response.output_item.added", "output_index": index, "item": initial}
            yield {"type": "response.content_part.added", "item_id": item["id"], "output_index": index,
                   "content_index": 0, "part": {"type": "output_text", "text": ""}}
            yield {"type": "response.output_text.delta", "item_id": item["id"], "output_index": index,
                   "content_index": 0, "delta": item["content"][0]["text"]}
            yield {"type": "response.output_text.done", "item_id": item["id"], "output_index": index,
                   "content_index": 0, "text": item["content"][0]["text"]}
            yield {"type": "response.content_part.done", "item_id": item["id"], "output_index": index,
                   "content_index": 0, "part": item["content"][0]}
        yield {"type": "response.output_item.done", "output_index": index, "item": item}
    yield {"type": "response.completed", "response": {
        "id": response_id, "object": "response", "created_at": int(time.time()), "status": "completed",
        "model": model, "output": output,
        "usage": {"input_tokens": 1, "output_tokens": 1, "total_tokens": 2},
    }}


@pytest.mark.skipif(not os.environ.get("SOVEREN_TEST_CODEX_BINARY"), reason="requires pinned native Codex binary")
@pytest.mark.parametrize("deepseek", [False, True], ids=["responses", "deepseek-flash"])
def test_native_restart_continuation_preserves_completed_tools_and_trusted_callbacks(tmp_path, deepseek):
    model = "deepseek-flash" if deepseek else "continuation-probe"
    schema = {"type": "object", "properties": {"answer": {"type": "string"}},
              "required": ["answer"], "additionalProperties": False}
    final = '{"answer":"continued-final"}' if deepseek else "continued-final"
    requests = []
    request_paths = []
    waiting_after_read = threading.Event()
    release_waiter = threading.Event()
    errors = []

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *_args):
            pass

        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            requests.append(body)
            request_paths.append(self.path)
            number = len(requests)
            if number == 2:
                waiting_after_read.set()
                release_waiter.wait(30)
            if number in (1, 3):
                name = "read_first" if number == 1 else "read_second"
                if deepseek:
                    wire_name = next((tool["name"] for tool in body.get("tools", [])
                                      if tool.get("type") == "function"
                                      and tool.get("name", "").startswith(f"probe_{name}_")), None)
                else:
                    namespace = next((tool for tool in body.get("tools", []) if tool.get("name") == "probe"), {})
                    wire_name = name if name in {tool.get("name") for tool in namespace.get("tools", [])} else None
                if wire_name is None:
                    errors.append(f"Missing persisted dynamic tool: {name}")
                    self.send_error(500)
                    return
                output = [{"type": "function_call", "id": f"fc_{number}", "call_id": f"call_{number}",
                           "name": wire_name, "arguments": "{}", "status": "completed"}]
                if not deepseek:
                    output[0]["namespace"] = "probe"
                else:
                    output.insert(0, {"type": "reasoning", "id": f"rs_{number}", "summary": [],
                                      "content": [{"type": "reasoning_text", "text": f"synthetic-reasoning-{number}"}]})
            else:
                text = "SYNTHETIC_COMPACTION_SUMMARY" if number == 5 else final
                output = [{"id": f"msg_{number}", "type": "message", "role": "assistant", "status": "completed",
                           "phase": "final_answer", "content": [{"type": "output_text", "text": text}]}]
            try:
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Connection", "close")
                self.end_headers()
                for sequence, event in enumerate(_events(output, f"response_{number}", model)):
                    if deepseek:
                        event["sequence_number"] = sequence
                    self.wfile.write(f"event: {event['type']}\ndata: {json.dumps(event)}\n\n".encode())
                    self.wfile.flush()
                if not deepseek:
                    self.wfile.write(b"data: [DONE]\n\n")
                self.wfile.flush()
            except (BrokenPipeError, ConnectionResetError):
                # The first process deliberately cancels its blocked provider stream.
                if number != 2:
                    raise

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    codex_home = tmp_path / "codex-home"
    codex_home.mkdir()
    path = "/bindings/fake" if deepseek else "/v1"
    base_url = f"http://127.0.0.1:{server.server_address[1]}{path}"
    if not deepseek:
        (codex_home / "config.toml").write_text(
            f'model = "{model}"\nmodel_provider = "probe"\n'
            '[model_providers.probe]\nname = "probe"\n'
            f'base_url = "{base_url}"\n'
            'wire_api = "responses"\nrequires_openai_auth = false\nsupports_websockets = false\n'
        )
    scope = ConversationScope("tenant-a", "chat-a")
    execution = ToolExecutionContext(scope, "execution-a", "task-a")
    allowlist = (("probe", "read_first"), ("probe", "read_second"))
    calls = []

    class LoopbackBroker:
        async def provision_http_credential(self, handle, *, credential, binding):
            assert credential == b"synthetic-native-key"
            assert binding.target_origin == "https://api.deepseek.com"
            assert binding.responses_model == model
            assert binding.scope == "conversation"
            return CredentialBrokerCapability(base_url=base_url, network_ip="127.0.0.1")

        async def revoke_http_credential(self, handle, *, name, scope="conversation"):
            raise AssertionError("static credentials do not revoke within a turn")

    def backend(provisioning):
        registry = DynamicToolRegistry()
        registry.bind_conversation(tenant_id=scope.tenant_id, source_id=scope.source_id)

        async def read(call):
            assert call.execution_context == execution
            assert call.namespace == "probe"
            calls.append((call.thread_id, call.turn_id, call.tool))
            return DynamicToolResult.text("first-file-result" if call.tool == "read_first" else "second-file-result")

        for name in ("read_first", "read_second"):
            registry.register(DynamicToolSpec(name, "Synthetic code read", {"type": "object", "properties": {}},
                                             namespace="probe", defer_loading=deepseek), read)
        command = [os.environ["SOVEREN_TEST_CODEX_BINARY"], "app-server", "--listen", "stdio://"]
        catalog = Path(__file__).resolve().parents[1] / "deploy/sandbox/deepseek-flash-models.json"
        for override in provisioning.config_overrides:
            if override.startswith("model_catalog_json="):
                override = f"model_catalog_json={json.dumps(str(catalog))}"
            command.extend(("-c", override))
        assert "synthetic-native-key" not in repr((command, provisioning.launch_env))
        return CodexAppServerBackend(
            command=command, codex_home=codex_home, model=model, dynamic_tools=registry,
            flat_dynamic_tools=provisioning.flat_dynamic_tools,
            request_timeout_s=10, turn_timeout_s=15,
        )

    async def run():
        provisioning = CodexCredentialProvisioning()
        if deepseek:
            handle = SandboxHandle("test", "test", scope.tenant_id, scope.source_id, str(tmp_path), str(codex_home))
            provisioning = await CodexDeepSeekCredentials("synthetic-native-key").provision(LoopbackBroker(), handle)
        first, second = backend(provisioning), None
        spec = OpenSpec("codex_cli", str(tmp_path / "work"), conversation_scope=scope,
                        dynamic_tool_allowlist=allowlist)
        try:
            opened = await first.open(spec)
            receipt = await first.send_with_context(
                opened.backend_session_id, "ORIGINAL_CODE_ANALYSIS_REQUEST", execution_context=execution,
                output_schema=None, dynamic_tool_allowlist=allowlist,
            )
            assert await asyncio.to_thread(waiting_after_read.wait, 20), errors
            paused = await first.pause_delivery(opened.backend_session_id, receipt)
            assert paused.status == "interrupted"
            release_waiter.set()
            await first.shutdown()
            second = backend(provisioning)
            resumed = await second.resume(spec, opened.backend_session_id)
            assert resumed.backend_session_id == opened.backend_session_id
            continued = await second.send_with_context(
                resumed.backend_session_id, "CONTINUE_FROM_PRIOR_TOOL_RESULT", execution_context=execution,
                output_schema=schema if deepseek else None, dynamic_tool_allowlist=allowlist,
            )
            result = await second.capture_delivery_with_watchdog(
                resumed.backend_session_id, continued, timeout_s=15, idle_timeout_s=10,
            )
            assert not result.timed_out
            assert result.text == final
            assert [call[2] for call in calls] == ["read_first", "read_second"]
            assert {call[0] for call in calls} == {opened.backend_session_id}
            assert calls[0][1] != calls[1][1]
            resumed_input = json.dumps(requests[2]["input"])
            assert "first-file-result" in resumed_input
            assert resumed_input.count("ORIGINAL_CODE_ANALYSIS_REQUEST") == 1
            assert resumed_input.count("CONTINUE_FROM_PRIOR_TOOL_RESULT") == 1
            assert not errors
            if deepseek:
                assert requests[0]["instructions"].startswith("You are a coding assistant.")
                assert requests[0]["reasoning"] == {"effort": "high"}
                assert len(requests) == 4
                assert requests[3]["text"]["format"]["type"] == "json_schema"
                assert requests[3]["text"]["format"]["schema"] == schema
                assert "second-file-result" in json.dumps(requests[3]["input"])
                assert "synthetic-reasoning-3" in json.dumps(requests[3]["input"])
                assert "synthetic-reasoning-1" in resumed_input
                assert all(request["store"] is False and "previous_response_id" not in request for request in requests)
                unsupported = [tool.get("name") for request in requests for tool in request["tools"]
                               if tool["type"] not in {"function", "custom"}]
                assert not unsupported
                assert second._client is not None
                thread_id = resumed.backend_session_id
                await second._client.request("thread/compact/start", {"threadId": thread_id})
                async with asyncio.timeout(10):
                    while True:
                        thread = await second._client.request("thread/read", {"threadId": thread_id,
                                                                               "includeTurns": True})
                        last_turn = thread["thread"]["turns"][-1]
                        if last_turn["status"] == "completed" and any(
                            item["type"] == "contextCompaction" for item in last_turn["items"]
                        ):
                            break
                        await asyncio.sleep(0.1)
                await second.shutdown()
                second = backend(provisioning)
                await second.resume(spec, thread_id)
                after_compact = await second.send_with_context(
                    thread_id, "CONTINUE_AFTER_COMPACTION", execution_context=execution,
                    output_schema=schema, dynamic_tool_allowlist=allowlist,
                )
                post_compact = await second.capture_delivery_with_watchdog(
                    thread_id, after_compact, timeout_s=15, idle_timeout_s=10,
                )
                assert post_compact.text == final
                assert request_paths == [f"{path}/responses"] * 6
                assert "SYNTHETIC_COMPACTION_SUMMARY" in json.dumps(requests[5]["input"])
            await second.close(resumed.backend_session_id)
        finally:
            release_waiter.set()
            await first.shutdown()
            if second is not None:
                await second.shutdown()

    try:
        asyncio.run(asyncio.wait_for(run(), timeout=60))
    finally:
        release_waiter.set()
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
