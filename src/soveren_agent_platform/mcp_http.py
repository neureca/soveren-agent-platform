"""HTTP ingress for tools registered by a Soveren application."""

from __future__ import annotations

import asyncio
import json
import logging
import re
import socket
from collections.abc import Awaitable, Callable, Iterator, Sequence
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass
from urllib.parse import urlsplit

import uvicorn
from jsonschema import Draft202012Validator, ValidationError
from mcp import types
from mcp.server.auth.middleware.auth_context import AuthContextMiddleware, get_access_token
from mcp.server.auth.middleware.bearer_auth import BearerAuthBackend, RequireAuthMiddleware
from mcp.server.auth.provider import TokenVerifier
from mcp.server.auth.routes import build_resource_metadata_url, create_protected_resource_routes
from mcp.server.lowlevel import Server
from mcp.server.streamable_http_manager import StreamableHTTPSessionManager
from mcp.server.transport_security import TransportSecuritySettings
from pydantic import AnyHttpUrl
from starlette.applications import Starlette
from starlette.middleware import Middleware
from starlette.middleware.authentication import AuthenticationMiddleware
from starlette.routing import Route

from soveren_agent_platform.json_types import JsonObject

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class McpCaller:
    client_id: str
    subject: str
    scopes: frozenset[str]


class McpToolError(Exception):
    """A public, machine-readable tool error with a safe message."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code


@dataclass(frozen=True, slots=True)
class McpTool:
    name: str
    description: str
    scope: str
    input_schema: JsonObject
    output_schema: JsonObject
    handle: Callable[[McpCaller, JsonObject], Awaitable[JsonObject]]


def _error(code: str, message: str) -> types.CallToolResult:
    error = {"error": code, "message": message}
    return types.CallToolResult(
        isError=True,
        content=[types.TextContent(type="text", text=json.dumps(error, ensure_ascii=False))],
        structuredContent=error,
    )


def _caller() -> McpCaller | None:
    token = get_access_token()
    if token is None:
        return None
    return McpCaller(token.client_id, token.subject or token.client_id, frozenset(token.scopes))


def create_mcp_http_app(
    *,
    name: str,
    resource_url: str,
    issuer_url: str,
    verifier: TokenVerifier,
    tools: Sequence[McpTool],
    allowed_origins: Sequence[str] = (),
) -> Starlette:
    """Build a stateless Streamable HTTP resource server at /mcp."""
    resource = AnyHttpUrl(resource_url)
    issuer = AnyHttpUrl(issuer_url)
    if (resource.scheme != "https" or resource.path != "/mcp" or resource.query
            or resource.fragment or resource.username or resource.password):
        raise ValueError("MCP resource_url must be an HTTPS URL ending in /mcp")
    if (issuer.scheme != "https" or issuer.query or issuer.fragment
            or issuer.username or issuer.password):
        raise ValueError("MCP issuer_url must be an HTTPS issuer URL")
    parsed_resource = urlsplit(str(resource))

    by_name: dict[str, McpTool] = {}
    advertised: dict[str, types.Tool] = {}
    for tool in tools:
        if not re.fullmatch(r"[A-Za-z0-9_.-]{1,128}", tool.name) or tool.name in by_name:
            raise ValueError("MCP tool names must be valid and unique")
        if not tool.scope or any(char.isspace() for char in tool.scope):
            raise ValueError("MCP tools must declare a permission scope")
        Draft202012Validator.check_schema(tool.input_schema)
        Draft202012Validator.check_schema(tool.output_schema)
        by_name[tool.name] = tool
        advertised[tool.name] = types.Tool(
            name=tool.name,
            description=tool.description,
            inputSchema=tool.input_schema,
            outputSchema=tool.output_schema,
        )

    server: Server = Server(name)

    @server.list_tools()
    async def list_tools() -> list[types.Tool]:
        caller = _caller()
        if caller is None:
            return []
        return [advertised[tool.name] for tool in by_name.values() if tool.scope in caller.scopes]

    @server.call_tool(validate_input=False)
    async def call_tool(name: str, arguments: JsonObject) -> types.CallToolResult:
        caller = _caller()
        tool = by_name.get(name)
        if caller is None or tool is None or tool.scope not in caller.scopes:
            return _error("tool_unavailable", "Tool is unavailable to this caller.")
        try:
            Draft202012Validator(tool.input_schema).validate(arguments)
        except ValidationError:
            return _error("invalid_arguments", "Arguments do not match the tool schema.")
        try:
            result = await tool.handle(caller, arguments)
            Draft202012Validator(tool.output_schema).validate(result)
            text = json.dumps(result, ensure_ascii=False, allow_nan=False)
        except McpToolError as exc:
            return _error(exc.code, str(exc))
        except Exception as exc:
            logger.error("MCP tool failed name=%s error_type=%s", name, type(exc).__name__)
            return _error("tool_failed", "Tool execution failed.")
        return types.CallToolResult(
            content=[types.TextContent(type="text", text=text)], structuredContent=result,
        )

    manager = StreamableHTTPSessionManager(
        app=server,
        json_response=True,
        stateless=True,
        max_request_body_size=256 * 1024,
        security_settings=TransportSecuritySettings(
            enable_dns_rebinding_protection=True,
            allowed_hosts=[parsed_resource.netloc],
            allowed_origins=list(allowed_origins),
        ),
    )

    @asynccontextmanager
    async def lifespan(_app: Starlette):
        async with manager.run():
            yield

    return Starlette(
        routes=[
            Route(
                "/mcp",
                RequireAuthMiddleware(
                    manager.handle_request, [], build_resource_metadata_url(resource),
                ),
            ),
            *create_protected_resource_routes(
                resource_url=resource,
                authorization_servers=[issuer],
                scopes_supported=sorted({tool.scope for tool in tools}),
            ),
        ],
        middleware=[
            Middleware(AuthenticationMiddleware, backend=BearerAuthBackend(
                verifier, resource_server_url=resource,
            )),
            Middleware(AuthContextMiddleware),
        ],
        lifespan=lifespan,
    )


class _ManagedServer(uvicorn.Server):
    @contextmanager
    def capture_signals(self) -> Iterator[None]:
        # The application supervisor owns process signal handlers.
        yield


async def run_mcp_http(app: Starlette, stop_event: asyncio.Event, *, port: int) -> None:
    """Run on loopback behind the application's HTTPS reverse proxy."""
    if stop_event.is_set():
        return
    server = _ManagedServer(uvicorn.Config(
        app, host="127.0.0.1", port=port, proxy_headers=False, access_log=False,
        log_config=None, ws="none", limit_concurrency=32, timeout_graceful_shutdown=10,
    ))
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind(("127.0.0.1", port))
        serving = asyncio.create_task(server.serve(sockets=[listener]))
        stopping = asyncio.create_task(stop_event.wait())
        try:
            await asyncio.wait((serving, stopping), return_when=asyncio.FIRST_COMPLETED)
            if serving.done() and not stop_event.is_set():
                await serving
                raise RuntimeError("MCP listener exited before application shutdown")
        finally:
            stopping.cancel()
            server.should_exit = True
            await asyncio.gather(stopping, return_exceptions=True)
            await serving
