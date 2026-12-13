import asyncio

import httpx
from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client
from mcp.server.auth.provider import AccessToken

from soveren_agent_platform.mcp_http import McpTool, create_mcp_http_app

_RESOURCE = "https://agent.example/mcp"


class Verifier:
    async def verify_token(self, token):
        if token == "wrong-audience":
            return AccessToken(
                token=token, client_id="writer", scopes=["write"],
                resource="https://other.example/mcp",
            )
        if token in {"writer", "reader"}:
            return AccessToken(
                token=token, client_id=token, scopes=["write" if token == "writer" else "read"],
                resource=_RESOURCE,
            )
        return None


def test_streamable_mcp_tool_authorization_and_validation():
    asyncio.run(_exercise())


async def _exercise():
    calls = []

    async def handle(caller, params):
        calls.append(caller.client_id)
        return {"value": params["value"]}

    schema = {
        "type": "object", "required": ["value"], "additionalProperties": False,
        "properties": {"value": {"type": "integer"}},
    }
    app = create_mcp_http_app(
        name="test", issuer_url="https://issuer.example", resource_url=_RESOURCE,
        verifier=Verifier(), tools=(
            McpTool("write_note", "Write a note", "write", schema, schema, handle),
            McpTool("read_note", "Read a note", "read", schema, schema, handle),
        ),
    )
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as http:
            assert (await http.post(_RESOURCE)).status_code == 401
            assert (await http.post(_RESOURCE, headers={"Authorization": "Bearer wrong-audience"})).status_code == 401
            discovery = await http.get("https://agent.example/.well-known/oauth-protected-resource/mcp")
            assert discovery.json()["authorization_servers"] == ["https://issuer.example/"]

        async def exercise_role(role, allowed, denied):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), headers={"Authorization": f"Bearer {role}"},
            ) as http:
                async with streamable_http_client(_RESOURCE, http_client=http) as (read, write, _):
                    async with ClientSession(read, write) as session:
                        await session.initialize()
                        assert [tool.name for tool in (await session.list_tools()).tools] == [allowed]
                        forbidden = await session.call_tool(denied, {"value": 7})
                        assert forbidden.isError
                        assert forbidden.structuredContent["error"] == "tool_unavailable"
                        invalid = await session.call_tool(allowed, {"value": "bad"})
                        assert invalid.structuredContent["error"] == "invalid_arguments"
                        result = await session.call_tool(allowed, {"value": 7})
                        assert not result.isError
                        assert result.structuredContent == {"value": 7}

        await asyncio.gather(
            exercise_role("writer", "write_note", "read_note"),
            exercise_role("reader", "read_note", "write_note"),
        )
        assert sorted(calls) == ["reader", "writer"]

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            headers={"Authorization": "Bearer writer"},
        ) as http:
            assert (await http.post(
                _RESOURCE, headers={"Origin": "https://untrusted.example"}, json={},
            )).status_code == 403
            assert (await http.post(
                _RESOURCE, headers={"Host": "untrusted.example"}, json={},
            )).status_code == 421
