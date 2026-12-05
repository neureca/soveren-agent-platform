"""Credential provisioning for sandboxed Codex runtimes."""

from __future__ import annotations

import asyncio
import json
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Protocol, runtime_checkable
from urllib.parse import urlsplit

from soveren_agent_platform.sandbox import (
    CredentialBrokerPolicy,
    CredentialBrokerProvisioner,
    HttpCredentialBinding,
    HttpCredentialBrokerProvisioner,
    SandboxHandle,
    SandboxManager,
)

MAX_AUTH_FILE_BYTES = 1024 * 1024


@dataclass(frozen=True, slots=True)
class CodexClientInfo:
    """Application identity supplied to the native app-server initialize request."""

    name: str
    version: str
    title: str | None = None

    def __post_init__(self) -> None:
        values = (self.name, self.version) + ((self.title,) if self.title is not None else ())
        for value in values:
            if not isinstance(value, str) or not value.strip() or len(value) > 256 or not value.isprintable():
                raise ValueError("Codex client identity fields must be printable, non-empty and at most 256 chars")


@dataclass(frozen=True, slots=True)
class CodexCredentialProvisioning:
    """Non-secret launch configuration produced by a credential provider."""

    config_overrides: tuple[str, ...] = ()
    launch_env: tuple[tuple[str, str], ...] = ()
    sandbox_metadata: tuple[tuple[str, str], ...] = ()
    client_info: CodexClientInfo | None = None
    flat_dynamic_tools: bool = False


@runtime_checkable
class CodexCredentialProvider(Protocol):
    async def provision(
        self,
        manager: SandboxManager,
        handle: SandboxHandle,
    ) -> CodexCredentialProvisioning:
        ...


@runtime_checkable
class CodexTurnCredentialProvider(Protocol):
    async def refresh_for_turn(
        self, manager: SandboxManager, handle: SandboxHandle,
    ) -> CodexCredentialProvisioning | None:
        """Refresh bindings; return changed launch configuration when needed."""
        ...


@dataclass(frozen=True, slots=True)
class ExistingCodexCredentials:
    """Use credentials already persisted in the tenant CODEX_HOME."""

    async def provision(
        self,
        manager: SandboxManager,
        handle: SandboxHandle,
    ) -> CodexCredentialProvisioning:
        return CodexCredentialProvisioning()


@dataclass(frozen=True, slots=True)
class CodexApiKeyCredentials:
    """Route Codex through a tenant-isolated broker without exposing its API key."""

    api_key: str = field(repr=False)
    policy: CredentialBrokerPolicy = field(default_factory=CredentialBrokerPolicy)

    def __post_init__(self) -> None:
        object.__setattr__(self, "api_key", _normalize_api_key(self.api_key))

    async def provision(
        self,
        manager: SandboxManager,
        handle: SandboxHandle,
    ) -> CodexCredentialProvisioning:
        if not isinstance(manager, CredentialBrokerProvisioner):
            raise TypeError("Codex API-key credentials require a credential-broker sandbox manager")
        endpoint = await manager.provision_credential_broker(
            handle,
            api_key=self.api_key.encode("ascii"),
            policy=self.policy,
        )
        _validate_broker_base_url(endpoint.base_url)
        return _broker_configuration(
            provider_id="soveren_credential_broker",
            provider_name="Soveren Credential Broker",
            base_url=endpoint.base_url,
            network_ip=endpoint.network_ip,
        )


@dataclass(frozen=True, slots=True)
class CodexDeepSeekCredentials:
    """Authorize DeepSeek Flash through a conversation-private HTTP Responses binding."""

    api_key: str = field(repr=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "api_key", _normalize_api_key(self.api_key))

    async def provision(
        self, manager: SandboxManager, handle: SandboxHandle,
    ) -> CodexCredentialProvisioning:
        if not isinstance(manager, HttpCredentialBrokerProvisioner):
            raise TypeError("DeepSeek credentials require a protected HTTP credential broker")
        endpoint = await manager.provision_http_credential(
            handle,
            credential=self.api_key.encode("ascii"),
            binding=HttpCredentialBinding(
                name="soveren-deepseek-flash",
                target_origin="https://api.deepseek.com",
                allowed_methods=("POST",),
                allowed_path_prefixes=("/responses",),
                responses_model="deepseek-flash",
            ),
        )
        parsed = urlsplit(endpoint.base_url)
        if (
            parsed.scheme != "http" or not parsed.hostname
            or parsed.username is not None or parsed.password is not None
            or parsed.query or parsed.fragment
            or not re.fullmatch(r"/bindings/[A-Za-z0-9_-]+", parsed.path)
        ):
            raise ValueError("credential broker returned an invalid DeepSeek capability URL")
        return _broker_configuration(
            provider_id="soveren_deepseek",
            provider_name="DeepSeek",
            base_url=endpoint.base_url,
            network_ip=endpoint.network_ip,
            extra_config=(
                'model_catalog_json="/opt/soveren/deepseek-flash-models.json"',
                'model_reasoning_summary="none"',
                'web_search="disabled"',
                "features.apps=false",
                "features.plugins=false",
                "features.image_generation=false",
                "features.multi_agent=false",
                "features.browser_use=false",
                "features.tool_search=false",
            ),
            flat_dynamic_tools=True,
        )


@dataclass(frozen=True, slots=True)
class CodexAuthFileCredentials:
    """Provision a trusted local Codex auth cache into the tenant CODEX_HOME."""

    path: Path

    async def provision(
        self,
        manager: SandboxManager,
        handle: SandboxHandle,
    ) -> CodexCredentialProvisioning:
        data = await asyncio.to_thread(self.path.read_bytes)
        if not data or len(data) > MAX_AUTH_FILE_BYTES:
            raise ValueError("Codex auth file must be non-empty and at most 1 MiB")
        try:
            parsed = json.loads(data)
        except json.JSONDecodeError as exc:
            raise ValueError("Codex auth file must contain valid JSON") from exc
        if not isinstance(parsed, dict):
            raise ValueError("Codex auth file must contain a JSON object")
        await manager.run_command(
            handle,
            ["sh", "-c", 'umask 077; test -s "$CODEX_HOME/auth.json" || cat > "$CODEX_HOME/auth.json"'],
            input_data=data,
            env={"CODEX_HOME": handle.codex_home},
            workdir=handle.workspace_root,
        )
        return CodexCredentialProvisioning()


def _validate_broker_base_url(value: str) -> None:
    parsed = urlsplit(value)
    if (
        parsed.scheme not in {"http", "https"}
        or not parsed.hostname
        or parsed.username is not None
        or parsed.password is not None
        or parsed.query
        or parsed.fragment
        or parsed.path.rstrip("/") != "/v1"
    ):
        raise ValueError("credential broker returned an invalid Codex base URL")


def _normalize_api_key(value: str) -> str:
    normalized = value.strip()
    if not normalized:
        raise ValueError("Codex API key must not be empty")
    if not normalized.isascii():
        raise ValueError("Codex API key must be ASCII")
    if len(normalized) > 16 * 1024 or any(ord(character) < 33 or ord(character) > 126 for character in normalized):
        raise ValueError("Codex API key contains invalid characters")
    return normalized


def _broker_configuration(
    *,
    provider_id: str,
    provider_name: str,
    base_url: str,
    network_ip: str,
    extra_config: tuple[str, ...] = (),
    flat_dynamic_tools: bool = False,
) -> CodexCredentialProvisioning:
    broker_host = urlsplit(base_url).hostname
    assert broker_host is not None
    no_proxy = ",".join(dict.fromkeys((broker_host, network_ip)))
    prefix = f"model_providers.{provider_id}"
    return CodexCredentialProvisioning(
        config_overrides=(
            f"model_provider={json.dumps(provider_id)}",
            f"{prefix}.name={json.dumps(provider_name)}",
            f"{prefix}.base_url={json.dumps(base_url)}",
            f'{prefix}.wire_api="responses"',
            f"{prefix}.requires_openai_auth=false",
            f"{prefix}.supports_websockets=false",
            *extra_config,
        ),
        launch_env=(("NO_PROXY", no_proxy), ("no_proxy", no_proxy)),
        sandbox_metadata=(("credential_broker_ip", network_ip),),
        flat_dynamic_tools=flat_dynamic_tools,
    )
