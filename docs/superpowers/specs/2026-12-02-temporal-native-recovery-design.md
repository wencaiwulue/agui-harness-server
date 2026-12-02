# Temporal-Native Approval Recovery and Replaceable Harness/Sandbox Design

## Context

The current native execution path still depends on process-local SDK objects. `RunService.execution_for` and `NativeExecutionBackend.drivers` retain the `ExecutionSession`, SDK client, queue, stream task, pending permission futures, and tool inputs needed to resolve an approval. Temporal can assign a later Activity to any Worker, so a resume can fail even without a crash when another Worker receives it.

The current implementation also has incomplete replacement boundaries:

- `ExecutionBackend` mixes session creation, execution, resume, cancellation, and cleanup without a recovery contract.
- `HarnessDriver` assumes that an approval resolves a Future in the original SDK process.
- `Sandbox` omits lifecycle methods used by callers, and `LazySandbox` directly constructs an HTTP adapter.
- Workspace leases use a static generation of `"1"` rather than a durable, monotonic fence.
- Sandbox idempotency and in-flight outcome state live only in process memory.
- Native session identity may not be persisted before the first approval.
- Existing active Runs are sometimes classified as orphans instead of being recovered from a committed boundary.

This design targets both Worker-independent approval recovery and replaceable Harness/Sandbox implementations.

## Goals

- An approval can be resolved successfully after the original Worker has permanently disappeared.
- A resume never depends on process affinity, an SDK Future, or an in-memory driver registry.
- Claude and Codex implement the same Harness contract and contract tests.
- Kubernetes gVisor is the only production Sandbox implementation in this version, but its adapter is replaceable through a complete provider interface.
- Every committed fact survives Worker loss with RPO=0; Worker recovery completes within 60 seconds.
- A ToolCall is never executed before its preparation and native tool-use boundary are committed.
- A committed tool result is never re-executed during recovery.
- A lost mutating execution returns `EXECUTION_UNKNOWN`; it is never automatically replayed.
- No model credential, runner token, or webhook secret enters Temporal payloads, Session entries, AG-UI events, or application logs.

## Non-goals

- Additional Sandbox implementations such as local Docker, local processes, or a public remote HTTP service.
- Arbitrary user-defined Harness plugins or arbitrary MCP servers.
- Using Temporal History as the transcript or public event store.
- Turning every streamed SDK frame into a separate Temporal Activity.
- Old-data migration or a dual old/new production mode.
- Automatic replay of uncertain mutating tool side effects.

## Architectural decisions

### 1. Temporal orchestrates a Session; PostgreSQL owns the facts

A long-lived `AgentThreadWorkflow` per Session serializes prompt, resume, cancellation, follow-up, and timeout events. The Workflow carries only stable identifiers, the current generation, and references to the active Turn or interrupt. It does not contain transcript content, credentials, SDK objects, or provider-specific objects.

PostgreSQL stores Sessions, native transcript entries, subagent transcripts, Turns, ToolCalls, interrupts, AG-UI events, workspace leases, Sandbox references, generations, and execution-attempt records.

Process-local maps may exist only as performance caches. Correctness must remain unchanged when they are empty.

### 2. Approval is a durable checkpoint, not a suspended callback

On `approval_requested`, the system atomically commits the native tool-use boundary, ToolCall, interrupt, native session reference, public approval events, and `INTERRUPTED` Turn state. The Harness process is then closed and its credentials revoked.

Resume follows the same path whether or not the original Worker survived:

1. Validate and resolve every open interrupt and create the new Turn atomically.
2. If approved, execute the approved ToolCall through `ToolExecutor`; if denied, record the denial without contacting Sandbox.
3. Commit the tool result or denial to the SessionStore.
4. Construct a fresh Harness from the persisted native checkpoint and continue the model loop.

No operation tries to reconstruct or reuse an old SDK Future.

### 3. Harness executes models; ToolExecutor owns tool side effects

Harness adapters convert Claude/Codex protocol messages into shared domain events. They do not execute workspace tools directly. `ToolExecutor` owns idempotency, result persistence, outcome certainty, and Sandbox calls.

The SDK stream remains within one Turn Activity with heartbeats. Frames are committed directly to PostgreSQL rather than becoming individual Temporal Activities.

### 4. Sandbox is a complete replaceable provider port

Only Kubernetes gVisor is implemented for production. The port contains no Kubernetes API types and covers provision, execute, cancel, and destroy. Every operation is authorized by a durable workspace lease and current execution fence.

### 5. Every Activity attempt receives a new execution fence

`generation` increases for each new Turn. A separate `execution_token` is allocated for every Activity attempt. Native transcript writes, public state transitions, ToolCall updates, and Sandbox execution check both the current generation and active execution token.

Workflow Run ID alone is not a sufficient fence because multiple Activity attempts can belong to the same run.

## Components

### Stateless AG-UI API

- Validates identity, engine, model, workspace, and request shape.
- Creates or reads the Thread and writes an idempotent inbox event.
- Dispatches or signals the Session Workflow only after the inbox commit succeeds.
- Replays committed SSE events without starting work.
- Holds no execution ownership or start locks.

### Temporal Session Workflow

- Serializes all events for one Session.
- Starts one Turn Activity at a time and tracks its stable Turn ID.
- Waits for resume signals after an `INTERRUPTED` result.
- Handles cancellation and deadlines without storing credentials or transcript content.
- Uses continue-as-new for long histories with only stable identifiers and current generation.

### Turn Activity

- Calls `begin_turn` idempotently and allocates a new execution token for each attempt.
- Issues a new scoped credential lease for the attempt.
- Builds a Harness through `HarnessFactory`.
- Commits SDK messages and public events through the SessionStore.
- On approval, closes the Harness, revokes credentials, and returns `INTERRUPTED`.
- On terminal completion, commits the terminal state, destroys Sandbox resources, and revokes credentials.
- On retry, reads the durable boundary before deciding whether to continue, wait, or fail.

### HarnessFactory and HarnessDriver

```python
class HarnessDriver(Protocol):
    async def run(self, command: TurnCommand) -> AsyncIterator[HarnessEvent]: ...
    async def cancel(self) -> None: ...
    async def close(self) -> None: ...


class HarnessFactory(Protocol):
    def create(self, context: HarnessContext, credentials: CredentialLease) -> HarnessDriver: ...
```

`HarnessContext` contains tenant/session identifiers, native checkpoint, generation, execution token, model, and the SessionStore port. Provider-specific transport objects are not part of the public context.

`TurnCommand.kind` is `PROMPT` or `CONTINUE`:

- `PROMPT` starts a new user Turn.
- `CONTINUE` resumes from the persisted checkpoint after committed tool results or a denial.
- An adapter must not issue a duplicate user prompt or execute a ToolCall itself.

Claude uses the official Agent SDK's external SessionStore materialization/resume support. Codex uses app-server thread resume. Both adapters emit the same text, tool-call, approval, session-reference, usage, completion, and safe error events.

### SessionStore

The store port includes transaction-oriented operations equivalent to:

```text
begin_turn(...)
commit_transcript(entries, generation, execution_token)
request_approval(turn, tool_call, native_ref, interrupt, public_events)
resolve_interrupts_and_create_turn(...)
begin_tool_execution(tool_call, generation, execution_token)
commit_tool_result(tool_call, result, generation, execution_token)
append_public_event(...)
read_recovery_boundary(session_id)
```

Requirements:

- `request_approval` is one transaction, including public approval events and `INTERRUPTED` status.
- Resume validation, interrupt resolution, new Turn creation, and generation increment are one transaction.
- Transcript append remains ordered and idempotent by native UUID and subpath.
- Direct SDK-message commits and later mirror frames merge into one row without dropping mixed content or metadata, independent of arrival order.
- Sidechain/subagent messages are written to their native subpath, never copied into the main transcript.
- No token or stack-trace field is persisted.

### ToolExecutor

ToolCall states are `PREPARED`, `APPROVAL_REQUIRED`, `DISPATCHED`, `SUCCEEDED`, `FAILED`, `DENIED`, and `UNKNOWN`.

- An existing committed result is returned without execution.
- Read-only work may retry after timeout or Sandbox loss.
- A mutating ToolCall lost after `DISPATCHED` becomes `UNKNOWN` and produces `EXECUTION_UNKNOWN`.
- The idempotency key is stable across attempts: `(session_id, tool_call_id)`.
- Every state transition checks generation and execution token.
- Sandbox process memory is never the authoritative deduplication or outcome store.

### SandboxProvider

```python
class SandboxProvider(Protocol):
    async def provision(self, lease: WorkspaceLease) -> SandboxHandle: ...
    async def execute(self, handle: SandboxHandle, call: ToolCall) -> ToolResult: ...
    async def cancel(self, handle: SandboxHandle) -> None: ...
    async def destroy(self, handle: SandboxHandle) -> None: ...
```

The Kubernetes implementation creates one credential-free gVisor Pod per active Turn, mounts only the authorized PVC, disables ServiceAccount token mounting, uses a read-only root filesystem, drops capabilities, applies seccomp and resource limits, accepts ingress only from the Harness Worker, and denies other network access.

### WorkspaceProvider and CredentialBroker

WorkspaceProvider gains acquire/renew/release operations returning durable `WorkspaceLease` objects. Static generation `"1"` is removed.

CredentialBroker issues a new scoped lease per Activity attempt. Recovery never reconstructs a credential from stored data. Existing credential rows contain provider references only.

## Recovery matrix

| Failure point | Required recovery |
|---|---|
| Before prompt acknowledgement | Do not acknowledge; caller may retry |
| Turn created before model call | Resume that Turn without duplicating it |
| Partial transcript committed | Continue from the last committed boundary |
| Approval not committed | Do not expose an interrupt; rebuild the Harness |
| Approval committed | Wait for the existing OPEN interrupt; do not repeat the prompt |
| Resume committed before tool execution | Continue from the persisted decision |
| Before tool dispatch | Execute using the stable idempotency key and current fence |
| Tool result committed | Do not re-execute; continue only the Harness |
| Mutating tool lost after dispatch | Return `EXECUTION_UNKNOWN`; never replay automatically |
| Terminal state committed | Replay public events without starting work |

Activity retry first calls `read_recovery_boundary`; it never marks an existing active Run as an orphan solely because it is QUEUED or RUNNING.

## Security and observability

- Real upstream keys exist only in LiteLLM.
- Sandbox Pods receive no upstream key, Virtual Key, runner credential, or ServiceAccount token.
- Generated code cannot read Harness environment or storage.
- Operational records contain only safe tenant/session/turn/tool/sandbox identifiers, generation, execution token, and safe error codes.
- Mirror/commit failures close the tool-execution gate and interrupt the native process.
- Gate health is checked after mirror flush, after store waits, and immediately before Sandbox invocation.

## Testing and acceptance

### State machine and store tests

- Exercise every recovery-matrix row and duplicate request.
- Verify atomic approval and resume transactions.
- Verify stale generation and stale execution-token writes fail.
- Verify direct/mirror merging in both arrival orders and under concurrency.
- Verify subagent messages remain in their proper subpaths.

### Harness contract tests

Run the same suite against Claude and Codex fakes:

- Prompt, streamed text, tool-call conversion, approval, resume, cancellation, and session reference.
- CONTINUE after committed tool results without duplicate prompts or tool execution.
- Native process loss before and after approval.
- Safe error mapping without credentials or stack traces.

### Sandbox contract tests

- Provision/execute/cancel/destroy lifecycle.
- Lease, generation, execution-token, and idempotency enforcement.
- Read-only retry versus mutating unknown outcomes.
- Credential absence and network-policy checks.

### Real integration and E2E

- Use real Temporal and PostgreSQL; terminate the original Worker and resume on another Worker.
- Inject process termination before dispatch, before result commit, and after result commit.
- Run kind/gVisor E2E for Claude and Codex covering approval, resume, cancellation, replay, and credential isolation.
- Run real upstream smoke for both engines when corresponding credentials are available; otherwise report those checks as unverified.
- Verify Worker-loss recovery completes within 60 seconds and all committed facts survive.

## Rollout and compatibility

This is a new internal architecture with no old-data migration or dual production mode. Existing databases and PVCs are never automatically deleted. Rollback uses an older Git tag, Release, or packaged Chart rather than an in-place schema downgrade.
