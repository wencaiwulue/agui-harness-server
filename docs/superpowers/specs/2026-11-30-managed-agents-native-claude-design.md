# Managed Agents-Inspired Native Claude Redesign

## Context

This design applies the architectural lessons from Anthropic's [Scaling Managed Agents: Decoupling the brain from the hands](https://www.anthropic.com/research/managed-agents) to Harness Server.

The article separates an agent into three replaceable interfaces:

- **Session**: a durable, append-only record of what happened.
- **Harness**: the loop that calls Claude and routes tool calls.
- **Sandbox**: the environment that performs computation and edits files.

The article also describes recovering stateless harnesses from an external session log, provisioning execution environments only when needed, and ensuring that credentials are never reachable from generated code. Its TTFT measurements belong to Anthropic's service and are not acceptance targets for this project.

## Decisions and scope

The approved decisions are:

- This is a **new system**, with no compatibility or migration requirement for existing data or internal interfaces.
- The external protocol remains **AG-UI over HTTP/SSE**, with a new internal implementation.
- The first release supports **Claude Code's native harness only**. Codex is removed from the active implementation.
- The current code tree is replaced in one final cutover. Old Git tags, Releases and packaged Charts remain available for rollback/reference.
- The production targets remain **RTO <= 60 seconds** and **RPO = 0** for committed facts.
- Always-On follow-up, cron, deduplicated webhooks and PostgreSQL/pgvector long-term memory remain in scope.
- The first version has one active Sandbox per Turn. Multiple simultaneous execution environments per brain are a later extension.
- There is no SQLite production path and no SQLite-to-new-PostgreSQL migration path.

The existing `v0.0.2` behavior is a reference for business requirements, not an implementation constraint.

## Native Claude SDK capabilities

The design uses the installed Claude Agent SDK `0.2.182` interfaces, which were inspected directly:

- `ClaudeSDKClient` runs the native Claude Code harness.
- `ClaudeAgentOptions.session_store` mirrors native transcript entries to external storage.
- `session_store_flush="eager"` requests a flush after each frame, but flushing remains off the SDK read loop.
- `resume` materializes a session from the external store when the local transcript is absent.
- `list_subkeys()` supports materializing subagent transcripts.
- `resume_session_at` and `fork_session` permit an explicit recovery branch when required.
- `@tool(...)` and `create_sdk_mcp_server(...)` define fixed SDK MCP tools implemented by the Harness.
- `ClaudeAgentOptions.tools=[]` disables all built-in local tools.

The SDK's `SessionStore.append()` contract is not itself an RPO=0 guarantee. It retries some failures, logs other failures, does not retry timeouts, and can surface a `MirrorErrorMessage` while the subprocess continues. The Harness therefore needs a stricter commit gate described below.

## Architecture

### AG-UI API adapter

The stateless FastAPI control plane:

- Accepts AG-UI prompts, resume decisions, cancellation and replay requests.
- Converts prompts into `TurnCommand` objects.
- Maps committed Session events into AG-UI events.
- Converts between external `interruptId` and internal interrupt identifiers.
- Authorizes every Session, Turn, ToolCall, interrupt, workspace and backend reference against the configured trusted user header, default `X-User-ID`.
- Never treats arbitrary `forwardedProps` as permission to choose cwd, MCP servers, network policy, sandbox settings or arbitrary models.

API replicas hold no process-local execution ownership or start locks.

### Session Service

PostgreSQL is the only durable fact store. The logical schema contains:

- `sessions`: tenant, public thread ID, native Claude UUID, project key, generation and lifecycle state.
- `session_entries`: native transcript JSONB entries with tenant, session, subpath, storage sequence, optional native UUID and commit timestamp.
- `turns`: prompt, execution origin, workflow identity, fencing generation, status and safe terminal error information.
- `tool_calls`: stable tool-call ID, idempotency key, workspace lease, state, request hash, result reference and outcome certainty.
- `interrupts`: requested decision, expiry, fencing generation and resolution state.
- `workspace_leases`: tenant-scoped workspace-to-Sandbox binding and lifecycle state.
- `agui_events`: committed per-thread sequence and public event payload.
- Existing Always-On inbox, schedules, memory sources, memory versions and embeddings are redesigned to reference Session entries rather than the old RunService records.

Native transcript entries with a UUID are upserted by `(session, subpath, UUID)`. Entries without a UUID are appended in commit order. `list_subkeys()` must include all persisted subagent transcripts needed for native resume.

The Session Store never intentionally persists upstream keys, LiteLLM master keys, Virtual Keys, webhook bearer tokens, host secret paths or stack traces. User workspace content remains tenant-authorized data protected by PostgreSQL/CNPG access controls and storage encryption policy.

The Session interface exposes at least:

```text
wake(sessionId)
append(key, entries)
load(key)
list_subkeys(key)
getEvents(sessionId, after)
emitEvent(sessionId, event)
```

### Native Harness Worker

The Harness Worker runs Claude Code outside the Sandbox:

- Creates `ClaudeSDKClient` with a stable native session UUID and the PostgreSQL `SessionStore`.
- Uses eager transcript flushing and materializes native sessions from the Store after process loss.
- Disables local built-in tools with `tools=[]`.
- Registers a fixed SDK MCP server whose tool callbacks call the Sandbox port.
- Preserves native permission callbacks, repeated interrupt/resume, model budget limits, subagent transcripts and native context management.
- Uses a stable, server-controlled virtual cwd because SDK `0.2.182` derives the Session Store `project_key` from `options.cwd`; the worker derives the scope with `project_key_for_directory` and never accepts an arbitrary user cwd.
- Runs without user PVC mounts. Only a temporary local directory holds the SDK's secondary transcript copy.
- Holds the scoped LiteLLM Virtual Key only in the Harness process environment/memory.
- Uses the existing credential broker to obtain short-lived, run-scoped credentials without persisting them in Session entries, events, logs or workflow payloads.

The first fixed tool family covers Read, Write, Edit, Bash, Glob and Grep semantics through remote callbacks. Tool names, schemas, output-size limits and timeouts are controlled by the server, not request payloads. WebSearch/WebFetch are disabled by default; if enabled later, they use a separately controlled Tool Gateway rather than unrestricted Sandbox egress.

### Sandbox Service

A Sandbox is a cattle-style gVisor Pod provisioned only when a tool first needs it:

```text
provision({resources, workspaceLease})
execute(tool, input, idempotencyKey, fencingGeneration) -> ToolResult
cancel(executionId)
destroy(sandboxId)
```

The Sandbox:

- Has no upstream API key, LiteLLM master key, Virtual Key, webhook bearer token or ServiceAccount token.
- Mounts only the currently authorized user's workspace PVC.
- Has a read-only root filesystem, dropped capabilities, seccomp and resource limits.
- Exposes only the fixed tool executor, not arbitrary MCP configuration.
- Cannot reach LiteLLM, PostgreSQL, Temporal, the Kubernetes API or arbitrary external networks.
- Accepts requests only from Harness Pods through a default-deny NetworkPolicy and a valid workspace lease/fencing generation.
- Enforces request/output size limits, execution deadlines and cancellation.
- Persists no independent source of truth; execution outcome is committed through the Session Service before being treated as known.

The initial transport can remain an authenticated HTTP/JSON execution API. Transport details must not leak into the Harness or Session ports.

### Temporal orchestration and Always-On

Temporal coordinates durable execution but does not contain credentials or unserializable service objects:

- A per-Session Workflow serializes prompts, resume decisions, cancellation and follow-up timers.
- Turn Activities run native Harness work with heartbeat timeout 10 seconds.
- Workflow/run generation fencing prevents stale Workers from writing.
- Cron workflows publish deterministic inbox events.
- Webhook configuration stores only 64-character SHA-256 token hashes, tenant and Session identifiers.
- Webhook uniqueness remains `(source, source_event_id)`.
- Daily memory curation runs at 03:00 UTC.
- Long Session histories use continue-as-new with only stable identifiers and the current generation; PostgreSQL remains the content source of truth.

### Long-term memory

PostgreSQL/pgvector retains 1024-dimensional embeddings by default:

- Memory documents reference tenant and source Session entries.
- Curation creates new versions without deleting history.
- Source references survive supersession.
- No raw Virtual Key, Bearer Token, host secret path or stack trace is written to memory.
- Daily curation uses a controlled model route through LiteLLM and never requires Sandbox credentials.

## Commit and recovery semantics

### Commit gates

RPO=0 applies to facts acknowledged as committed. The implementation enforces:

1. A ToolCall preparation and its corresponding native `tool_use` transcript boundary must be committed before Sandbox execution.
2. AG-UI events are not acknowledged or emitted as committed until their PostgreSQL transaction succeeds.
3. Tool results are committed before they are treated as known or replayed into a recovered Harness.
4. If a SessionStore mirror reports an error, times out with uncertain commit state, or emits `MirrorErrorMessage`, the active Harness process is terminated and the Turn follows the uncertain-outcome path. The SDK must not be allowed to continue producing unrecorded side effects.
5. There is no SQLite dual write.

Because SDK eager flushing runs off the read loop, the Harness explicitly waits for the relevant Session commit before exposing events or executing tools. Claude may continue internal processing temporarily, but uncommitted actions cannot execute and uncommitted events cannot be externally acknowledged.

### ToolCall lifecycle

```text
PREPARED -> DISPATCHED -> COMMITTED
```

- Read-only tools may retry after timeout or Sandbox loss.
- Mutating tools with no committed outcome return `EXECUTION_UNKNOWN`; they are never automatically replayed.
- If the result is committed before Harness loss, recovery replays that result without re-executing the tool.
- A new generation may resume only when native transcript, tool outcome and public events share a consistent committed boundary.
- Open interrupts block ordinary new prompts. Decisions must match the current generation and remain within their TTL.
- Cancellation stops the active Harness and known Sandbox execution. A Turn is marked `CANCELLED` only when no dispatched mutation has an unknown outcome; otherwise it returns `EXECUTION_UNKNOWN`.

### Failure handling

- **Harness Worker loss:** Temporal detects the missing heartbeat and another replica takes over within 60 seconds.
- **Sandbox loss:** provision a replacement for safe/read-only work; an in-flight mutation becomes `EXECUTION_UNKNOWN`.
- **Database unavailable:** do not acknowledge new Turns, events, decisions or tool results.
- **CNPG failover:** synchronous `dataDurability=required` preserves committed facts; an unavailable synchronous replica pauses writes rather than weakening RPO.
- **Stale Worker:** fencing rejects Session, tool and event writes.
- **SSE disconnect:** replay from a committed sequence or Last-Event-ID without creating new work.

## Deployment and replacement

The Chart is rewritten for three application roles:

- `harness-server-control`: AG-UI API and control plane.
- `harness-server-harness`: native Claude Harness Workers.
- `harness-server-sandbox`: on-demand tool execution.

The HA profile uses at least two control and Harness replicas, Temporal frontend/history/matching/worker replicas, CNPG synchronous replication, anti-affinity, bounded probes and default-deny NetworkPolicies. A non-HA development profile may use one replica but still requires PostgreSQL and Temporal; it does not use SQLite.

The final cutover removes the old RunService, old in-Runner Harness, Codex driver/assets and obsolete configuration. Existing databases and PVCs are never automatically deleted. No old-data migration is provided. Rollback uses an old Git tag, Release and packaged Chart, not an in-place schema downgrade.

Implementation can be organized into independently testable modules, but the final cutover replaces the current production tree at once and does not retain a dual production path.

## Observability and performance

Structured operational records use:

```text
tenant_id / session_id / turn_id / tool_call_id / sandbox_id / correlation_id
```

Metrics and traces distinguish API, Session, Harness and Sandbox failures. Include:

- TTFT and time-to-first-tool.
- Sandbox provision and execution latency.
- Session mirror lag, failures and commit-gate waits.
- Tool idempotency hits and uncertain outcomes.
- Harness restarts and fencing rejections.
- SSE reconnect/replay behavior.
- Turn latency, quota/budget usage and memory curation outcomes.

No secret values or secret-bearing user content are added to operational logs. The article's performance percentages are not promises; compare against `v0.0.2` with a documented benchmark and report actual results.

## Acceptance matrix

### Native Harness contracts

- Session Store append is ordered and idempotent; load is deep-equal to appended entries.
- Subagent transcript keys are listed and restored.
- A native Claude session resumes from external storage when no local transcript exists.
- With `tools=[]`, local file and Shell built-ins cannot operate on the Harness filesystem.
- Remote tools preserve permission callbacks, repeated approvals, budgets and output limits.

### Security

- Sandbox inspection finds no model key, Virtual Key, bearer token or SA token.
- Generated code cannot read Harness environment variables or mount Harness storage.
- Sandbox network tests cannot reach LiteLLM, PostgreSQL, Temporal, Kubernetes API or arbitrary external endpoints.
- Tenant A cannot read or mutate tenant B's Sessions, events, ToolCalls, interrupts, workspaces or memories.
- Webhook and memory storage contain no raw bearer tokens.

### Failure and recovery

- No ToolCall executes before its preparation commit.
- A mutating tool lost in flight returns `EXECUTION_UNKNOWN` without automatic replay.
- A committed tool result is recovered without duplicate execution.
- Worker loss is detected and safely handled within 60 seconds.
- CNPG failover replays every committed event with no loss.
- Stale Worker writes are rejected.
- SSE replay has no duplicate committed sequence numbers.
- Database outage produces no new acknowledgement.

### Always-On and memory

- Follow-up executes exactly once after Worker recovery.
- A real cron occurrence creates one Turn.
- Duplicate production webhooks return duplicate status and create only one execution.
- Daily curation preserves source references, version history and 1024-dimensional embeddings.

### End-to-end and release verification

- Real kind/gVisor E2E covers prompt, remote file/Shell execution, approval, resume, cancellation and replay.
- Live Claude smoke uses a real LiteLLM route and verifies native session recovery and remote tool results.
- Linux GitHub Actions runs unit, contract, integration, Kubernetes and E2E tests.
- English and Simplified Chinese documentation describe the new architecture, security model and lack of old-data migration.
- No live compatibility claim is made without the corresponding real upstream smoke.

## Explicit non-goals for the first release

- Codex or other Harness engines.
- Old API compatibility shims or old-data migration.
- Multiple simultaneous Sandboxes per brain.
- Arbitrary user-provided MCP servers, cwd, network or Sandbox settings.
- A unified self-written replacement for the Claude Code agent loop.
- Automatic replay of uncertain tool side effects.
- A guarantee that Anthropic's TTFT improvements will transfer to this project.
