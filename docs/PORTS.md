# Soveren Agent Platform Ports

## Direction

The platform should depend on runtime guarantees, not on SQLite tables. SQLite
is the bundled default adapter; ports and their semantics are the contract.

Do not introduce a generic CRUD repository such as `save(table, dict)`. That
would hide the important semantics: leases, idempotency, retry/dead-letter,
FIFO mailbox draining, and transactional state transitions.

Instead, define ports per runtime boundary.

## Queue Port

Current port:

- `soveren_agent_platform.queue.contracts.DurableQueue`
- `soveren_agent_platform.queue.contracts.QueueEvent`
- `soveren_agent_platform.queue.sqlite.SQLiteEventQueue`

Required semantics:

- enqueue with `idempotency_key`
- claim due events with a lease
- reclaim expired leases
- expose the opaque `lease_token` on claimed work
- renew an unexpired lease with the current token
- mark done only with the current token
- mark retry or dead-letter only with the current token and attempt state
- explicitly `mark_dead_letter(event_id, lease_token=..., last_error=...)`
  for a typed non-retryable failure without artificially consuming attempts
- move an expired lease directly to dead-letter when it has already consumed
  the maximum attempt, rather than reclaiming it again
- permit explicit exhausted-lease recovery for an effect-aware worker only when
  that worker performs terminal reconciliation without invoking the effect
- accept an optional `tenant_id` claim scope and apply it to candidate selection
  and all expired/exhausted cleanup; omission means an intentional global worker

Idempotency keys are scoped to `tenant_id`. A replacement adapter must prevent
a stale owner from completing or reopening work after another owner reclaimed
the lease. A key replay with the same immutable input returns the adapter's
normal not-created result; the same key with different input raises
`IdempotencyConflictError`.

SQLite implements this with `event_queue`. RabbitMQ/SQS/NATS/Postgres/etc.
should implement the same semantics explicitly. If the broker does not support
delayed retries or idempotency natively, the adapter must provide that layer.
External `DurableQueue` adapters must implement the new `mark_dead_letter`
method before using the agent worker from 0.8.1. There is no fallback that
retries a terminal event through an older adapter.

All storage port methods that perform I/O are asynchronous. Bundled SQLite
adapters expose `await Adapter.open(...)`, async operations, and `await
adapter.close()`. Raw connections and synchronous transaction functions belong
to the adapter implementation and are not consumer integration APIs.

## Store Ports

The next database abstraction should be module-specific:

- `ActionStore`: conversation-scoped insert/get/approve/deny and guarded
  executing/queued/executed/failed/uncertain transitions
- `ActionDispatchEffects`: create an action and atomically route auto-approved actions to execution
- `SQLiteApprovalService`: atomically approve a manual action and enqueue its
  execution event
- `OutboundQueue`: conversation-scoped enqueue, optional tenant-scoped claim by
  channel, lease renewal, explicit leased/sending/sent/uncertain/dead-letter
  transitions, safe pre-send retry, atomic `enqueue_many` for one logical
  multipart response, and storage-enforced ordered multipart claims that cancel
  successors after an unsuccessful terminal predecessor.
  `ReplayableOutboundQueue` returns stable replay IDs through
  `enqueue_with_result` and is required by decision effects so a crash after
  enqueue can recover the original effect id.
- `CronStore`: validated idempotent insert, optional tenant-scoped claim and
  expired-lease cleanup, renew, immutable RRULE anchor, and atomic publication
  of one idempotent `CronJobDue` event with advancement of the current schedule.
  A crash cannot persist only one side of that boundary.
- `ScheduledJobStore`: conversation-scoped active-job listing and idempotent
  cancellation. A guessed job id cannot cross `(tenant_id, source_id)`;
  cancellation stops unpublished work and future recurrence without removing
  an already dispatched due event.
- `SessionStore`: conversation-scoped get session and set status
- `SessionMailboxStore`: enqueue prompt, claim next for idle session, mark sent/requeue/fail
- `SQLiteSessionLifecycle`: backend-aware session teardown, idle cleanup, and stale-close recovery
- `SessionInspector`: backend-specific live context reader for Codex, Claude, or other execution backends
- `SessionEventStore`: conversation-scoped append/read of session observations
- `SessionSnapshotStore`: conversation-scoped refresh/latest searchable session context snapshots
- `SessionIndexStore`: atomically deduplicate a conversation-scoped inspection
  across its full marker history, append the observation, and refresh its
  snapshot; an existing marker suppresses work only when the latest snapshot
  covers that marker event, otherwise the adapter repairs the snapshot without
  appending another event
- `BatchStore`: append inbound message, load batch state, atomically route batch into the next durable queue
- `RunStore`: claim a tenant/source/event/model/prompt operation, verify the
  immutable event fingerprint before returning cached planner output, and
  finalize only with the current run token
- `DecisionDispatchStore`: claim one tenant/source/event business decision,
  persist the first validated decision and original dispatch context, fence
  concurrent or stale owners with a lease token, and replay the completed
  result independently of later model or prompt versions; every persisted
  decision, context, and result is a strict recursive `JsonObject`, never an
  arbitrary Python object or implicitly stringified value
- `EffectReconciler`: conversation-scoped, audited, idempotent resolution of
  uncertain actions and outbound messages
- `MemoryStore`: remember/search/get/forget explicit app-neutral memory records
- `ConversationHistoryStore`: record, get, recent, FTS search with neighboring
  context, and bounded history pruning within one organization/conversation pair
- `DialogueStore`: atomically apply/replay an immutable scoped per-input plan;
  read its accepted plan, task and bounded transcript; list/search active task
  candidates; read actor focus and pending/resolved questions; and resolve
  confirmed task/question outbound references and inbound input references.
- `SandboxManager`: acquire/stop/destroy an execution sandbox, ensure container
  directories, run bounded setup commands, and build the app-server exec command

Each port should encode atomic operations, not expose table-shaped CRUD.
When an action executor proves that no effect started, the worker persists the
action's `executing -> queued` retry state before releasing its queue lease to
`retrying`. On the final attempt it instead persists `executing -> failed`
before moving the event to `dead_letter`. This ordering keeps an interruption
recoverable and terminalizes exhausted work without claiming an exactly-once
boundary across the action store and queue. If that final lease expires, the
action worker uses recovery-only claim mode: it never invokes the executor and
converges the action to `failed` or `uncertain` before closing the event. A
missing executor is a deterministic configuration failure, not an uncertain
external outcome.

Implemented store ports:

- `soveren_agent_platform.actions.contracts.ActionStore`
- `soveren_agent_platform.actions.sqlite.SQLiteActionStore`
- `soveren_agent_platform.decisions.effects.ActionDispatchEffects`
- `soveren_agent_platform.decisions.sqlite.SQLiteActionDispatchEffects`
- `soveren_agent_platform.outbound.contracts.OutboundQueue`
- `soveren_agent_platform.outbound.sqlite.SQLiteOutboundQueue`
- `soveren_agent_platform.cron.contracts.CronStore`
- `soveren_agent_platform.cron.contracts.ScheduledJobStore`
- `soveren_agent_platform.cron.sqlite.SQLiteCronStore`
- `soveren_agent_platform.batching.contracts.BatchStore`
- `soveren_agent_platform.batching.sqlite.SQLiteBatchStore`
- `soveren_agent_platform.sessions.contracts.SessionStore`
- `soveren_agent_platform.sessions.contracts.SessionMailboxStore`
- `soveren_agent_platform.sessions.contracts.SessionInspector`
- `soveren_agent_platform.sessions.contracts.SessionIndexStore`
- `soveren_agent_platform.sessions.contracts.SessionSnapshotStore`
- `soveren_agent_platform.sessions.lifecycle.SessionLifecyclePolicy`
- `soveren_agent_platform.sessions.lifecycle.SQLiteSessionLifecycle`
- `soveren_agent_platform.sessions.sqlite.SQLiteSessionStore`
- `soveren_agent_platform.sessions.sqlite.SQLiteSessionMailboxStore`
- `soveren_agent_platform.sessions.sqlite.SQLiteSessionIndexStore`
- `soveren_agent_platform.sessions.sqlite.SQLiteSessionSnapshotStore`
- `soveren_agent_platform.runs.contracts.RunStore`
- `soveren_agent_platform.runs.sqlite.SQLiteRunStore`
- `soveren_agent_platform.decisions.contracts.DecisionDispatchStore`
- `soveren_agent_platform.decisions.sqlite.SQLiteDecisionDispatchStore`
- `soveren_agent_platform.reconciliation.contracts.EffectReconciler`
- `soveren_agent_platform.reconciliation.sqlite.SQLiteEffectReconciler`
- `soveren_agent_platform.memory.contracts.MemoryStore`
- `soveren_agent_platform.memory.sqlite.SQLiteMemoryStore`
- `soveren_agent_platform.conversation_history.contracts.ConversationHistoryStore`
- `soveren_agent_platform.conversation_history.sqlite.SQLiteConversationHistoryStore`
- `soveren_agent_platform.dialogue.contracts.DialogueStore`
- `soveren_agent_platform.dialogue.sqlite.SQLiteDialogueStore`
- `soveren_agent_platform.sandbox.contracts.SandboxManager`
- `soveren_agent_platform.sandbox.contracts.CredentialBrokerProvisioner`
- `soveren_agent_platform.sandbox.contracts.HttpCredentialBrokerProvisioner`
- `soveren_agent_platform.sandbox.docker.DockerSandboxManager`

`DialogueStore.apply_plan(plan)` validates one route for every input and commits
the immutable plan and assignments atomically. Reusing a scoped plan id with
changed content raises `DialogueConflictError`; `get_plan(scope, plan_id)`
returns the accepted plan for crash recovery. A `create` route uses the
deterministic `new:<first_input_id>` key; later routes in the same plan may
attach to that key. Task revision changes only on close/cancel, so a normal
transcript append does not invalidate a waiting execution. `get_context(...,
through_input_id=...)` uses the stored message sequence to exclude later user
inputs even when their timestamps match, while including assistant responses
already confirmed at read time.

Question records retain their exact text, original inputs and the store-verified
candidate snapshot. A changed question prompt or candidate snapshot is an
optimistic refresh using the current question revision; it creates a new
generation, while unchanged extensions leave that generation intact. Confirmed
delivery is derived for the current generation only. Refresh authorization is
limited to the question actor or a scoped confirmed reply to that question;
historical replies may request refreshed wording but cannot resolve it.
`resolve_question` requires the pending question revision, current-generation
delivery for semantic answers, and a still-active candidate at its snapshotted
lifecycle revision. Another participant may resolve only by replying to a
confirmed message for the exact current generation. Scope, staleness or replay
conflicts are raised as `DialogueConflictError` for the app to handle without
silently changing assignment.

## LLM Backend Port

`soveren_agent_platform.llm.contracts.LlmBackend` is selected once when
`PlannerRuntime` is composed. `run_turn(...)` and `run_dispatch_turn(...)` do
not accept a replacement backend. This keeps provider, isolation, credentials,
and lifecycle choices in trusted application bootstrap rather than per-event
business code.

`SandboxedCodexRuntime` is both an `LlmBackend`, a durable Codex session facade,
and a runtime resource. It requires `LlmRequest.conversation_scope`, rejects a
model that differs from its bootstrap configuration, and resolves an internal
conversation-bound session adapter. Backend creation and registration happen
before backend I/O and are cached by the complete organization/conversation
pair. `open_session`, `enqueue_prompt`, and lifecycle operations reuse that same
adapter and the existing session store/mailbox contracts. The public session
open result exposes only the platform session id; backend session identity,
registry access, and restoration hooks stay behind the application composition
boundary.
The runtime reserves the `codex:` backend namespace. Its mailbox and automatic
lifecycle calls pass that ownership filter to the generic ports, preventing the
private Codex registry from claiming or closing custom sessions stored for the
same tenant. Generic callers omit the filter to retain the existing all-backend
behavior. When multiple mailbox workers share a tenant, every non-Codex worker
must use an explicit, non-overlapping prefix; `AgentPlatformApp` rejects
overlapping ownership in either registration order.
Planner structured output is an optional turn-level session capability. The
runtime applies `output_schema` only to planner turns; ordinary durable mailbox
delivery does not inherit or apply the planner schema.
`AgentPlatformApp.manage_resource(...)` owns runtime shutdown.

The generic session-to-LLM adapter remains available to platform
implementations, but it is not exported from the public LLM package. The
platform does not expose an unsandboxed Codex convenience backend because it
would make host execution easier to select than the supported external-agent
isolation path.

## Optional SQLite Turn Observation

`SQLiteTurnLatencyLogger` observes the bundled Telegram composition. It is not a
new durable store or delivery port: it reads existing queue/run/batch/outbound
state, with every lookup fenced by tenant and source. Correlated reply rows
must use the source agent event ID. It never mutates a command payload or effect
idempotency key, and a telemetry read failure cannot retry an already committed
effect. The only schema addition is an outbound correlation lookup index.

Native Codex request/capture can contribute process-local numeric event clocks
through `codex_turn_details` in the same summary. The JSON-RPC/session protocol,
`CaptureResult`, receipts and persisted payloads remain unchanged. Missing ACK,
first agent delta, completion or recovered historical clocks are unavailable.
Optional in-process `codex_turn_details.runtime` observes existing sandbox
prepare/acquire/refresh/build/shutdown and native ensure-thread boundaries.
Runtime union/residual accounting is task-owned and bounded; observation itself does not change
provider capabilities, method ordering, call counts, auth/egress policy, port
signatures or persisted data. Uncalled stages are unavailable and failed calls
are partial; nested duration fields must not be summed as exclusive spans.
The Docker adapter and ChatGPT-plan provider contribute optional task-owned
acquire/refresh detail groups to that same record: original lock/capacity waits,
egress/relay/firewall/probe, broker network/registry lifecycle, auth-file guard,
app token callback, binding and revocation. Timed locks preserve native
acquire/release and cancellation semantics. Shared broker spans use internal
parent ancestry; union coverage prevents nested double counting. Substeps use
the same bounded budget and nullable/partial metric contract, without new port
methods, data writes or per-stage logs. See `docs/API.md` for the static keys
and residual formulas.
`run_batching_worker` now forwards optional `idle_max_s` (default 5.0); the
Telegram factory calls it through `use_batching` when supplied
`batching_idle_max_s`. The polling cap does not change quiet-window semantics.

The collector emits one content-free terminal record per observed turn while
its bounded completion cache retains the event. In-process phase clocks are
monotonic. Restart, cache eviction or unobserved work produces unavailable or
partial measurements, not inferred durations or zero metrics. Emission is
best-effort; durable exactly-once logs and crash-recovered spans require a
separate durable contract. Alternative storage adapters do not have to implement
this optional observer. `LlmResponse` duration and usage/cost fields admit
`None`; the session adapter supplies measured open/send/capture duration but
keeps unreported usage/cost unavailable.

## Sandbox Port

Sandboxing is an optional generic execution-plane port. It exists so Codex,
Claude, or other tool-capable session backends can run behind a conversation
boundary without making the whole platform depend on one sandbox product.
Externally triggered Codex workloads use this port through
`AgentPlatformApp.configure_sandboxed_codex(...)`; local unsandboxed execution
is limited to explicitly composed trusted processes.

The port is deliberately narrow:

- `acquire(SandboxSpec) -> SandboxHandle`
- `stop(SandboxHandle)`
- `destroy(SandboxHandle)`
- `ensure_directory(SandboxHandle, path)`
- `run_command(SandboxHandle, command, input_data, env, workdir)`
- `exec_command(SandboxHandle, command, env, workdir, interactive)`

API-key isolation is a separate trusted capability:

- `provision_credential_broker(SandboxHandle, api_key, CredentialBrokerPolicy)`
  returns a non-secret conversation-network endpoint.
- `provision_http_credential(SandboxHandle, credential, HttpCredentialBinding)`
  returns an opaque conversation-network capability for one fixed HTTPS origin.
- `revoke_http_credential(SandboxHandle, name, scope)` removes the selected binding;
  conversation scope is the default and tenant scope must be explicit.

`HttpCredentialBinding.responses_model` requires exactly `POST /responses` to
the fixed origin. The broker accepts JSON for the configured model and rejects
subpaths and query parameters. This policy uses a distinct registry binding kind
so broker versions without the check reject it during provisioning.

`CodexCredentialProvider.provision` may also return `CodexClientInfo` for native
client attribution. Providers with rotating protected credentials can implement
the optional `CodexTurnCredentialProvider.refresh_for_turn(manager, handle)`.
The supported conversation runtime checks the trusted tenant before delegation,
retains the provider selected by successful provisioning and calls the hook
after reacquiring the sandbox, before `turn/start`. A hook failure/cancellation
cannot submit a new turn. Providers without the hook retain startup-only
provisioning. Sandbox replacement performs full provisioning again. A hook may
return `CodexCredentialProvisioning` with current launch configuration. Changed
configuration requires app-server recreation/resume and cannot interrupt
accepted turns: admission fails until their capture completes. Returning `None`
means the existing launch configuration remains valid.

`CodexChatGPTPlanCredentials` uses this hook to update a stable
conversation-scoped HTTP binding. Its access-token callback must obtain a fresh,
verified `ChatGPTPlanAccessToken` from an application-owned OAuth session.
The minimum remaining lifetime is configurable (180 seconds by default); the app
must choose a reserve covering its maximum turn duration. The platform rejects
expired/expiring grants rather than performing OAuth or retrying an invalid
grant. Every preparation/grant error revokes the current conversation binding,
including a transient callback error or cancellation, with shielded revocation
drain. `CodexCredentialUnavailable` is terminal for the event; a revocation
cleanup failure preserves that classification in the exception group. Other
callback errors retain their type and are not converted to reauthorization state.
Cancellation-safe remote rotation,
atomic durable persistence and coalescing across conversations/processes belong
to the callback owner, not this provider's local binding lock.

The generic credential provisioner is intentionally separate from `SandboxManager`.
Sandbox implementations that cannot provide protected HTTP credentials still satisfy
the execution port; consumers must test for `HttpCredentialBrokerProvisioner` before
using that optional capability. The bundled `SandboxedCodexAppServerBackend` performs
that check in its high-level provision/revoke methods.

The bundled Docker implementation uses host Docker as a trusted infrastructure
dependency and creates sibling containers with memory, CPU, PID, disk, temporary
storage, user, and network limits. It labels tenant-owned containers and networks with
tenant and conversation hashes, not raw ids; shared infrastructure has only platform
ownership labels. It rejects host/container namespace sharing and any
network outside its infrastructure allowlist. Capacity belongs to one manager
instance. `AgentPlatformApp.configure_sandboxed_codex(...)` owns that process
composition root for planner and persistent-session workloads, rejects a second
process runtime, and defaults to four active conversation sandboxes. Docker
manager and sandbox backend construction are not public integration ports.
Docker CLI operations are wall-clock bounded; timeout or caller cancellation
terminates and reaps the child process before returning.
An idle stop removes that tenant's registry and network attachments from the shared
broker but keeps active bindings only in the current manager process, allowing the same
stopped sandbox to resume without capability churn. The broker container is removed
when no active tenant registry remains. Process restart intentionally loses all manager
registries; the consuming application must provision credentials again from its durable
secret store.
The sandboxed Codex adapter stops an idle sandbox only after both its pending
turn set and its in-flight backend-operation count reach zero. Open durable
threads remain resumable identities and do not consume an active sandbox slot.
Implementations must not reclaim a sandbox while a turn is pending or an `open`,
`send`, `capture`, or `close` call that already reserved the backend is awaiting
I/O. When capacity is exhausted, conversations wait in FIFO order. Idle release
claims cover only queued demand not already covered by free capacity or another
claim. An idle backend either stops and completes its claim or returns it when
it becomes active or cleanup cannot release capacity; transient stop failures
remain eligible for retry with bounded backoff. The Docker implementation emits
structured capacity lifecycle logs with active, waiting, limit, and
wait-duration fields; it does not expose the manager through the business facade.
Existing stateful Docker sandboxes tolerate only image-reference drift: they
keep their actual image and writable state until explicit destruction, while
new conversations use the configured image. Every other resolved-spec or
hardening-policy change remains a fail-closed incompatibility. The stateless
shared egress proxy is replaced automatically for an image or upstream-policy change under the
same firewall-policy version only when no managed conversation container is
running; old proxy-specific allow rules are removed while conversation-network
drop rules remain installed. A firewall-policy version change requires an
explicit matching rule migration and otherwise fails closed.
Optional `SandboxEgressUpstream` groups are composed only through trusted
`AgentPlatformApp.configure_sandboxed_codex(egress_upstreams=(...))`.
They apply to the single shared proxy and are not part of `SandboxSpec` or a
per-request tool contract. Each exact destination hostname must use its assigned
parent without direct or cross-group fallback; unlisted hostnames remain direct.
Normalized duplicate hostnames are rejected, including duplicates assigned to
the same proxy. Different hostname groups sharing a proxy URL are combined;
group order does not change policy identity or trigger needless rotation. Private
destination and selected unresolved-host denies precede forwarding. The manager
checks actual container environment against the expected policy and requires
the routing-capable image label when enabled; a stale image/configuration
cannot silently restore direct traffic. A loopback host proxy requires a
separate operator-provided bridge listener with a Squid-only host firewall rule;
the platform never exposes a host service itself.
An optional `egress_host_relays` tuple of `DockerEgressHostRelay(proxy_url=...)`
opts configured host parents into the Docker adapter's synchronous INPUT guard.
It is separate from `SandboxEgressUpstream` and the execution port. Only
`host.docker.internal` or private IPv4 endpoints assigned to the Docker host
are supported. Acquisition inspects the actual Squid public identity, atomically
installs its IP/MAC allow and endpoint-specific INPUT hook without an intermediate
DROP for the working generation, then performs a two-second TCP probe from Squid.
The mutation's named helper completes under the egress lock before cancellation
propagates; timeout/failed-response cleanup confirms Docker removal or fails
setup. Retry fences the same owned helper name before another mutation.
Unavailable parents log a
group-local diagnostic without failing acquisition. A missing/invalid identity
or failed firewall operation aborts setup; it is not classified as parent
unavailability. Removed/rotated relay policy revokes the old owned allow chain.
Listener lifetime, boot policy, and service forwarding remain host-owned.

The Docker socket is not a tenant capability. The platform deployment owns
Docker access and must never expose it through model tools, conversation sandboxes, or
ordinary app handlers. Product integrations configure organization/conversation boundaries and
resource profiles; they do not pass arbitrary Docker options. Protected credentials
are streamed as one atomic tenant-scoped registry update to the shared credential broker
and never enter the conversation sandbox. Trusted personal auth-file providers still use `run_command` stdin;
their cache is intentionally sandbox-local. Neither path places secret bytes in
Docker arguments, environment metadata, or labels.

The high-level Docker manager automatically creates one internal network per
conversation, a public uplink network, one small shared egress proxy, one shared
credential broker per Docker host, and host `DOCKER-USER`/`INPUT` rules.
Conversation bridge networks disable Docker inter-container connectivity; the
host rules add only the explicit proxy and broker paths.
The packaged compose file can pre-create the shared
proxy and public network; conversation networks remain manager-owned. Conversation
containers can reach only their Squid address on port 3128 and the broker address on
port 8080; they cannot route
directly to peer containers, the Docker bridge gateway, or public networks. The
manager rejects an existing conversation network unless its ownership labels match,
and broker/proxy response rules accept only established or related connections
from their declared service ports. The proxy blocks private, loopback,
link-local, and cloud metadata destinations
before forwarding public HTTP/HTTPS traffic. The broker's built-in OpenAI binding
has a fixed upstream and exposes only the two Codex Responses API POST routes.
Generic bindings use opaque capabilities, fixed public HTTPS origins, explicit method
and path-prefix policy, and per-conversation-network authorization. The broker derives
the tenant from the destination address of its conversation-network interface before
looking up a binding; request headers, paths, query parameters, and bodies cannot select
another tenant. One interface address cannot belong to multiple tenant registries.
Credentials exist only in trusted manager and broker process memory. Idle stop discards
that tenant's broker copy;
explicit revocation, conversation destruction, or process exit discards the applicable
manager copy. Broker containers have no direct public-network attachment and use the
managed Squid proxy for every upstream. Binding policy bounds request-body read time and
complete upstream response time as well as size, queue wait, rate, and concurrency so a
slow partial upload or slow-drip response cannot occupy a request slot forever. Binding
runtime counters survive secret/configuration replacement.
Per-tenant and broker-wide in-flight limits and cgroup-bounded aggregate body budgets
apply in addition to per-binding limits. After a bounded body is read, registry
revalidation and forwarding admission share the registry-update lock; revoke denies
requests not yet admitted, while admitted requests may finish. Tenant lifecycle
serialization and one shared broker lock keep container, network, registry, and
stop/idle-removal mutations in one ordering boundary. An uncertain shared-registry
update decommissions the broker and therefore temporarily affects every active tenant;
the next broker prepare or provision restores all active in-memory registries fail-closed.

The Docker implementation verifies live network ownership, container process
generation/health, attachment/IP and firewall on warm acquire. Only an identical
successfully acknowledged registry payload in that same generation may skip its
admin write. Provisioning current SIWC credentials always writes; restart,
uncertainty, revocation and removal invalidate prior acknowledgements. First use
after broker restart restores all active registries. Ownership failure removes
the serving broker; foreign or stale grants are not a successful warm state.
Network rule groups use a single ownership-fenced helper under a manager-wide
lock, atomic exact-rule `iptables-restore --noflush`, and post-apply verification.
Caller cancellation drains the helper; unknown cleanup aborts setup. No port
capability or credential callback frequency changes. The matching broker image
provides a stdlib admin entrypoint with the existing stdin/Unix socket framing,
size limits, Unix permissions and a bounded exchange deadline. Old admin commands
remain accepted by the new image; the new manager cannot run against an old image.
The optional trusted composition argument `credential_broker_image` selects the
broker image only. Its default remains the existing release reference; it does
not expose Docker options or image selection to tenant/session/model inputs.

Other sandbox drivers are outside the MVP scope. If one is added later, it
should implement the same port and preserve the same ownership boundary.

## Memory Port

Memory is an explicit app-controlled capability, not implicit prompt state.
The bundled SQLite adapter stores `memory_records` with organization,
conversation, scope, subject, kind, text, metadata, confidence, optional expiry,
and a soft-delete timestamp. All read/write operations require both
`tenant_id` and `source_id`; organization-wide knowledge must use a separate,
explicitly authorized app tool.

The reusable dynamic tool registration point is
`soveren_agent_platform.memory.register_memory_tools`, which exposes:

- `platform_memory/search_memory`
- `platform_memory/get_memory`
- `platform_memory/remember` only when `allow_write=True`
- `platform_memory/forget` only when `allow_write=True`

Apps decide whether to register these tools and whether memory results are
inserted into planner prompts. Write tools are disabled by default so model
access to memory remains an explicit policy choice.
Text search uses the bundled SQLite FTS index over all eligible records before
applying the result limit. Empty-token searches retain newest-first ordering.

## Conversation History Port

Conversation history is an automatic record of exchanged messages, separate
from app-controlled semantic memory. Inbound projection is committed together
with durable batching ingress. Outbound projection is committed together with
the confirmed `sent` transition; an uncertain outcome appears only after an
explicit `sent` reconciliation.

Every read, search, write, and prune requires both `tenant_id` and `source_id`.
The bundled SQLite adapter uses FTS over the full conversation before applying
the result limit and returns bounded neighboring messages around each hit. The
optional `platform_conversation` dynamic tools expose only recent reads and
search, bind their registry to one conversation, and do not expose raw routing
identifiers to the model.
Participant labels remain stable for the lifetime of the conversation-bound
tool registry. Channel-provided display names are exposed by default alongside
those labels, as are normalized public usernames when available; raw user ids
are not. When an author id is unavailable, the normalized username keeps
participant references distinct. Search terms are bounded and delegated to the
configured SQLite FTS tokenizer; an empty query returns no matches. It does not
claim semantic or morphological retrieval. Model-tool output has a fixed byte
budget and reports result, context, field, and pagination truncation explicitly.
History pruning removes this searchable projection only. It does not claim to
erase the source batching, outbound, run, or session records.

`TelegramChatRegistry.list_registered(tenant_id, limit)` returns a bounded list
of active group chat ids for trusted server code. The optional
`platform_telegram_groups` tools bind to one private Telegram conversation and
use that registry plus live Telegram membership before every cross-chat read.
They accept only opaque group references emitted by the current tool registry,
not raw chat ids; search still calls `ConversationHistoryStore.search` with the
authorized `(tenant_id, group source_id)` pair. An unregistered group, a user
who has left, a bot without administrator status, or an unavailable membership
check yields no history. The default conversation history tools stay source-bound.

## Session Indexing

Session routing is backend-neutral. Routers consume `runtime_sessions`,
`session_mailbox` state, and `runtime_session_context_snapshots`; they should
not call Codex, Claude, tmux, or app-server APIs directly.

Two workers own different parts of session lifecycle:

- `session_mailbox` owns delivery to a concrete session. It waits for idle
  sessions, marks them busy while sending, records input/output events, and
  refreshes the snapshot after successful capture.
- `session_indexer` owns asynchronous discovery/enrichment. It reads active
  sessions from `SessionStore`, delegates live reads to backend-specific
  `SessionInspector` implementations, then uses `SessionIndexStore` to record a
  new observation and refresh its snapshot in one atomic operation. Marker
  deduplication covers the full history for that private conversation. The
  bundled adapter also heals state left by an older split write: when a marker
  event exists but the latest snapshot is absent or points to an older event,
  it refreshes the snapshot in the same transaction without duplicating the
  event. `SessionIndexUpdate.recorded` means an event was appended;
  `snapshot_id` means snapshot work was committed.

`SessionInspection` owns its direction and reported session identity. The
worker verifies that identity against the selected `RuntimeSession` before
persistence. Ordinary inspector and index-store failures are item-local and do
not stop later sessions in the batch. Consecutive index-store failures are
bounded across items and passes; exhausting that budget terminates the worker so
permanent write failures reach the supervisor. Cancellation remains
worker-terminal; failure to list active sessions remains a whole-pass failure.
`SessionStore.list_active(...)` returns sessions in stable ID order and accepts
an optional exclusive `after_session_id`. The worker keeps that cursor only in
process memory so every active session is eventually visited without adding a
durable scheduler or delivery guarantee. Restarting the worker starts a new
scan from the first active session.

Idle cleanup is exposed through `SQLiteSessionLifecycle` rather than a mandatory daemon:
`lifecycle.close_idle_sessions(...)` selects only idle sessions by TTL and per-source
active-session limits, skips sessions with `queued`/`sending` mailbox items,
delegates teardown to the registered `SessionBackend`, then records the
close/failure in platform tables. This keeps resource policy in the app while
keeping teardown semantics in the platform. Its optional `backend_prefix`
restricts both TTL and per-source counting to one adapter-owned backend
namespace.

Mailbox enqueue and lifecycle claim use SQLite write transactions so either a
prompt is queued before cleanup sees pending work, or cleanup claims the session
before enqueue can target it. Enqueue is only accepted for `idle` or `busy`
sessions.
Mailbox decision idempotency and optional action ids are scoped by
`(tenant_id, source_id)`.

All public session, event, snapshot, and mailbox operations that address a
concrete session require its owning `tenant_id` and `source_id`. Mailbox-ready
targets carry both `session_id` and `source_id`; a worker must not rediscover a
conversation from an unscoped session id. A replacement adapter must return no
record or reject the operation when any ownership component does not match.

Backend send and capture are separate durable phases. Once a mailbox item has a
durable acceptance timestamp, retries may recapture that backend operation but
must not resend the prompt. A stale send without durable acceptance is terminal
and explicitly uncertain. This is an at-most-once policy at the send boundary,
not an exactly-once guarantee.
Backends may implement the optional `DeliveryCaptureBackend` capability to bind
recovery to the persisted `SendReceipt`; Codex uses it to read the exact accepted
turn rather than whichever turn happens to be newest after an app-server restart.
The mailbox validates both `SendReceipt` and `CaptureResult` at the adapter
boundary. A malformed receipt is treated as an uncertain send and never retried;
a malformed capture follows accepted-delivery retry/failure semantics instead of
escaping with the mailbox row left in `sending` forever.
Backends may also implement `DeliveryAbortBackend`. After the persisted
acceptance-age deadline, the mailbox passes that same receipt to abort the exact
operation before recording failure. Abort is best effort: cleanup errors are
recorded with the failed delivery, and the prompt is never resent.
Conversation-bound backends and inspectors expose `tenant_id` and `source_id`;
every open, delivery, close, and inspection path rejects a resource bound to
another organization or conversation. Correct
registry wiring is therefore not itself the isolation boundary.
`ConversationScope` carries the trusted pair through `LlmRequest` and
`OpenSpec`. Bound backends reject an absent scope as well as a mismatch before
backend I/O. Plain Codex backends derive their boundary from a bound
`DynamicToolRegistry`, so adapting the backend to the planner contract cannot
hide the tool registry's owner. Scope values remain control-plane data and are
not serialized into prompts, model metadata, or dynamic tool calls.
Backend `timed_out` capture results remain pending without consuming transport
failure attempts. The mailbox enforces a separate persisted acceptance-age
deadline so active work can be polled after restart without waiting forever.
The Codex implementation interrupts the exact turn, attempts thread archive,
and releases transient turn state. Terminal live state is released after capture;
pending timed-out state remains available until it becomes terminal or its
thread is archived or aborted.
Session LLM calls treat a backend `timed_out` result as a timeout and enforce
the request deadline around send/capture. Lifecycle cancellation records a
failed state before propagating, while stale `closing` recovery records an
explicitly uncertain close outcome.

Codex app-server support is exposed as a `CodexThreadInspector`, behind the
generic `SessionInspector` port. App-specific routing LLMs may receive platform
tools such as `search_session_snapshots` or `get_session_context`, but those
tools must read the generalized platform index and only use backend inspectors
as bounded enrichment. The reusable dynamic tool registration point is
`soveren_agent_platform.sessions.SQLiteSessionDirectoryTools.register(...)`, which exposes:

- `platform_sessions/list_runtime_sessions`
- `platform_sessions/search_session_snapshots`
- `platform_sessions/get_session_context`
- `platform_sessions/refresh_session_candidate`

Registration requires `source_id`; every tool operation is confined to that
source and the model cannot override it. Model-facing payloads omit raw
source and backend-session identifiers.

## Migration Ports

The bundled SQLite adapter ships SQL migrations applied with namespace
`platform`. Other storage adapters should provide their own bootstrap/schema
management while preserving the same platform ports.

Consumer bootstrap API:

```text
await bootstrap_platform_storage(db_path)
```

Raw migration runners remain inside the bundled adapter. Applications own and
run their separate schema pipeline before starting platform workers.

For existing SQLite apps, adoption must support a baseline/compatibility path:
if a table already exists and matches the platform contract, mark the platform
migration as applied instead of recreating the table.

## Optional GitHub integration boundary

`soveren_agent_platform.github.GitHubConnector` is a concrete optional host-side
integration, not a storage port or a generic HTTP proxy. `GitHubAccess` contains
one trusted `ConversationScope` and immutable `GitHubRepositoryAccess` grants.
`register_github_tools(registry, connector, scope=scope)` binds the existing
registry and captures that scope outside model arguments. Both registration and
`connector.execute(scope, operation, arguments)` reject mismatched scope; repo,
operation, ref, PR and resolved commit grants are checked before provider I/O.
Tool arguments/results are JSON edge payloads; immutable config and snapshots
are typed value objects. No replaceable connector engine or persistence is added.

The app owns connector creation and terminal `revoke()` / `await close()` after
its tool calls stop. Startup/token creation are lazy. Refresh is single-flight
and on demand within 120 seconds of expiry, including after idle periods. The
current refresh waiters share one result, including 403/5xx/timeout failure; a
later call may start a new attempt. One caller's cancellation does not cancel
its peers. Cancelling the final waiter cancels and joins its refresh task;
revoke cancels it, and close joins it before closing the HTTP client. There is
no periodic refresh task or retained failure cache. A GET
401 permits one token refresh/retry; a second 401 terminally disables this
connector. Other failures do not retry. A failed refresh never uses the previous
token. Local revoke discards credentials and denies further reads/results;
already forwarded GitHub requests may finish upstream. `close()` also closes
the HTTP client. Remote uninstall/revocation is observed on the next provider
request; pinned identities are not a remote authorization freshness check.

Refs and PR base/head identities pin once per connector lifetime. Concurrent
initial reads share one in-progress attempt per repository/ref or repository/PR,
including failures, without serializing independent selections. Only successful
snapshots are retained. One waiter can cancel independently; final cancellation
joins the abandoned read, revoke cancels it, and close joins it. Tree/blob SHA
and decoded byte counts are checked before returning cited content; inconsistent
provider envelopes are errors, not successful empty reads. No fallback
to a default branch is allowed. Read tools accept only commits resolved in this
connector and repository; no arbitrary URL, REST method, token or scope input.
PR diffs use immutable compare `base...head`, report merge-base identity, and
never paginate a mutable PR-files endpoint. GitHub compare exposes at most 300
files on page 1; commit pagination cannot recover more files. Missing patches,
provider limits, output windows and provider-unknown patch completeness remain
explicit. See [API](API.md#optional-read-only-github) for bounds/error codes.

### Durable planner execution journal

`RunCheckpointStore` is an optional extension to `RunStore`. Its load/save
operations require the current running run's lease token; `SQLiteRunStore`
implements them on `agent_runs.llm_checkpoint_json`. `PlannerRuntime` exposes
that lease-bound persistence as `LlmExecutionJournal` on `LlmRequest.journal`.
The journal identifies the stable run, while `SessionLlmBackend` constructs the
native binding from its actual effective execution settings.

The same lease-bound journal also implements `ResponsesExecutionJournal` for
`DeepSeekResponsesBackend`. It saves a separate version-2
`ResponsesExecutionCheckpoint`, bound to `deepseek_responses` and its model.
Existing `LlmExecutionJournal.load()` and `.save()` keep the native checkpoint
contract. The Responses variant carries the original input, provider items,
each returned function result and the total deadline. Before dispatch it saves
the active call ID, then atomically replaces that marker with the result. A
retry resumes the remaining calls and provider rounds. A marker with no result
indicates an ambiguous outcome and stops replay. Both formats use the same run
column and lease token.

`ResumableSessionBackend` extends native sessions with trusted `resume` and
exact-receipt `pause_delivery`. `DeliveryPauseResult` distinguishes a completed
final result, a confirmed interruption and an unresolved pending delivery.
Only a confirmed interruption permits a new continuation turn. Unknown turn
acceptance, conflicting bindings and missing native history fail closed.


## Analysis budgets, progress and truthful task status (0.14)

Applications may opt into `PlannerRuntimeConfig(total_timeout_s=600, idle_timeout_s=120,
timeout_s=600)`. The total deadline is stored in the existing lease-fenced LLM
checkpoint before native thread creation. Setup, retries and retry backoff consume
the same deadline; a retry cannot reset it. Legacy checkpoints without a deadline
acquire one at their first budgeted attempt. Completed checkpoint replay remains
valid after expiry. Budget exhaustion is terminal and aborts the exact delivery;
idle expiration pauses the acknowledged turn and retains its tool results for retry.

`WatchdogCaptureBackend.capture_delivery_with_watchdog` bounds exact-turn capture
without the legacy native 180-second capture ceiling. The optional native idle
watchdog observes agent/reasoning deltas, validated item lifecycle events and
trusted tool calls/results for the selected thread and turn. Heartbeats, unrelated
turns and reconnect errors do not constitute progress. Absence of observable
progress is a recovery signal, not proof that inference is permanently stuck.
Native JSON-RPC requests remain separately bounded to 15 seconds. GitHub HTTP
requests have a 20-second total, 5-second connection and 15-second read timeout;
the complete GitHub operation remains bounded to 45 seconds.

Optional `AgentEventObserver.on_event_outcome` receives `done`, `retrying` or
`dead_letter` only after the owning queue transition succeeds with its current
lease. Presentation callback failures are bounded and cannot retry a committed
business effect. Cancellation is not reported as a terminal error callback.

`QueueStatusReader.execution_for_reference` reads a bounded, indexed snapshot from
the existing queue, scoped by tenant, source, recipient and a trusted host-selected payload reference.
It exposes queue state and lease expiration, not inferred model thoughts or
completion percentages. Applications own correlation policy and user-facing copy.
The reader prefers a live lease, then pending work, then the latest terminal insertion; UUID order never stands for input order. The dialogue `status` route freezes a host-generated response in the existing route plan and records the input without executing the task, changing
its focus/lifecycle, or adding a status poll to model history. No second execution
queue, task engine or progress-history store is introduced. SQLite migration032
adds only the scoped queue-status index; no manual backfill is required.

Accepted dialogue assignments carry the final task lifecycle after all routes in the batch. A status acknowledgement uses that immutable lifecycle so cancel/close wins over a previously observed queue state. Missing optional fields in old plans/results preserve their original fingerprint and replay.

### GitHub history authorization

History/commit/compare operations stay in the optional host connector and use
the existing registry and immutable snapshots. Historical objects need a resolved
anchor and provider ancestry proof; they do not create an app persistence model.
Apps retain ownership of persisted ref pins, interval selection and user-facing
change reports. Optional PR-from-refs grants are immutable and preserve explicit
PR-number behavior; discovery cannot authorize an unapproved feature head. The
existing fixed origin, bounded response/deadline, revocation and safe-error
boundaries also apply to history and diff. No clone, new index or write API.


## MCP tools

`McpTool` is an app-provided asynchronous handler with input and output JSON
schemas and a required scope. Handlers receive a caller derived from the
application's token verifier. The adapter enforces scope on listing and direct
invocation, validates arguments and results, and maps explicit `McpToolError`
values to structured tool errors. Each request reauthenticates. The MCP adapter
does not retry a handler or assign business operation IDs.
