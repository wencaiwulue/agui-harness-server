"""Codex app-server harness driver implementation.

Integrates with Codex CLI's JSON-RPC app-server protocol for AI execution.
"""
from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import os
import signal
import subprocess
from collections.abc import AsyncIterator
from dataclasses import replace
from pathlib import Path
from typing import Any

from agui_harness.domain import (
    CONTINUATION_PROMPT,
    EngineEvent,
    StartRunCommand,
    ToolCall,
    ToolResult,
    TurnCommand,
    TurnKind,
)
from agui_harness.errors import HarnessError
from agui_harness.runner.drivers.base import BaseDriver


class JsonRpcProcess:
    """Manages the Codex JSON-RPC process lifecycle and communication."""

    def __init__(self, spec, workspace_path=None, home_path=None):
        """Initialize with session spec and Worker-local Codex paths."""
        self.spec = spec
        self.workspace_path = workspace_path or spec.workspace_path
        self.home_path = home_path or spec.home_path
        self._process: asyncio.subprocess.Process | None = None
        self._pending_requests: dict[str, asyncio.Future] = {}
        self._next_id = 1
        self._reader_task: asyncio.Task | None = None
        self._notification_queue: asyncio.Queue[dict | None] = asyncio.Queue()

    async def start(self) -> None:
        """Start the Codex app-server process."""
        # Validate spec and lease before starting
        if not self.spec:
            raise HarnessError("invalid_spec", "Session spec is required to start Codex process")
        if not self.spec.lease:
            raise HarnessError("missing_lease", "Credential lease is required to start Codex process")
        if not self.workspace_path:
            raise HarnessError("invalid_workspace", "Workspace path is required")
        if not os.path.exists(self.workspace_path):
            raise HarnessError(
                "workspace_not_found",
                f"Workspace path does not exist: {self.workspace_path}"
            )
        if not os.path.isdir(self.workspace_path):
            raise HarnessError(
                "invalid_workspace",
                f"Workspace path is not a directory: {self.workspace_path}"
            )

        # Build environment
        env = os.environ.copy()
        if self.home_path:
            env["CODEX_HOME"] = self.home_path
        env["OPENAI_API_KEY"] = self.spec.lease.token

        # Start the process
        self._process = await asyncio.create_subprocess_exec(
            "codex", "app-server", "--stdio",
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=env,
        )

        # Start the reader task
        self._reader_task = asyncio.create_task(self._read_stdout())

    async def _read_stdout(self) -> None:
        """Read and parse JSON-RPC messages from stdout."""
        try:
            while self._process and self._process.stdout:
                line_bytes = await self._process.stdout.readline()
                if not line_bytes:
                    break

                line = line_bytes.decode("utf-8", errors="replace").strip()
                if not line:
                    continue

                try:
                    message = json.loads(line)
                    await self._handle_message(message)
                except json.JSONDecodeError:
                    # Ignore invalid JSON lines but continue reading
                    continue
        except asyncio.CancelledError:
            pass
        except Exception as e:  # noqa: BLE001
            # Catch all exceptions from external SDK to ensure proper cleanup and error redaction
            await self._notification_queue.put({
                "method": "_internal_error",
                "params": {"error": str(e)}
            })
        finally:
            for future in self._pending_requests.values():
                if not future.done():
                    future.set_exception(RuntimeError("Codex app-server exited"))
            self._pending_requests.clear()
            # Always send sentinel to close the queue
            await self._notification_queue.put(None)

    async def _handle_message(self, message: dict) -> None:
        """Handle an incoming JSON-RPC message."""
        if "id" in message and message["id"] in self._pending_requests:
            # This is a response to a request we made
            future = self._pending_requests.pop(message["id"])
            if "result" in message:
                future.set_result(message["result"])
            elif "error" in message:
                future.set_exception(Exception(str(message["error"])))
        elif "method" in message:
            # This is a notification
            await self._notification_queue.put(message)

    async def request(self, method: str, params: dict) -> Any:
        """Send a JSON-RPC request and wait for the response."""
        request_id = str(self._next_id)
        self._next_id += 1

        request = {
            "jsonrpc": "2.0",
            "id": request_id,
            "method": method,
            "params": params,
        }

        future = asyncio.get_running_loop().create_future()
        self._pending_requests[request_id] = future

        if self._process and self._process.stdin:
            self._process.stdin.write(json.dumps(request).encode("utf-8") + b"\n")
            await self._process.stdin.drain()

        return await future

    async def notify(self, method: str, params: dict) -> None:
        """Send a JSON-RPC notification (no response expected)."""
        notification = {
            "jsonrpc": "2.0",
            "method": method,
            "params": params,
        }

        if self._process and self._process.stdin:
            self._process.stdin.write(json.dumps(notification).encode("utf-8") + b"\n")
            await self._process.stdin.drain()

    async def respond(self, request_id: str, result: dict) -> None:
        """Send a JSON-RPC response to an incoming request."""
        response = {
            "jsonrpc": "2.0",
            "id": request_id,
            "result": result,
        }

        if self._process and self._process.stdin:
            self._process.stdin.write(json.dumps(response).encode("utf-8") + b"\n")
            await self._process.stdin.drain()

    async def read_notifications(self) -> AsyncIterator[dict]:
        """Async iterator for reading notifications."""
        while True:
            notification = await self._notification_queue.get()
            if notification is None:
                break
            yield notification

    async def cancel(self) -> None:
        """Cancel the process and clean up."""
        if self._reader_task and not self._reader_task.done():
            self._reader_task.cancel()
            with contextlib.suppress(TimeoutError, asyncio.CancelledError):
                await asyncio.wait_for(self._reader_task, timeout=5.0)

        if self._process:
            # Try to terminate the process group
            try:
                if hasattr(os, "getpgid") and hasattr(os, "killpg"):
                    pgid = os.getpgid(self._process.pid)
                    os.killpg(pgid, signal.SIGTERM)
            except (OSError, ProcessLookupError):
                # Fall back to terminating just the process
                self._process.terminate()

            # Wait for it to exit
            try:
                await asyncio.wait_for(self._process.wait(), timeout=10.0)
            except TimeoutError:
                # Force kill if needed
                try:
                    if hasattr(os, "getpgid") and hasattr(os, "killpg"):
                        pgid = os.getpgid(self._process.pid)
                        os.killpg(pgid, signal.SIGKILL)
                except (OSError, ProcessLookupError):
                    self._process.kill()

    async def close(self) -> None:
        """Close the process and clean up all resources."""
        await self.cancel()

        # Fail all pending requests and clear them
        for request_id, future in list(self._pending_requests.items()):
            if not future.done():
                future.set_exception(Exception("Process closed"))
        self._pending_requests.clear()


class CodexDriver(BaseDriver):
    """Harness driver that integrates with Codex app-server JSON-RPC protocol."""

    def __init__(self, spec=None, rpc=None, session_store=None):
        """Initialize with optional RPC and durable native rollout store."""
        self.spec = spec
        self.rpc = rpc
        self.session_store = session_store
        self.native_session_ref = spec.native_session_ref if spec else None
        self.pending: dict[str, Any] = {}  # Maps interrupt_id → JSON-RPC request_id
        self.queue: asyncio.Queue[EngineEvent | None] = asyncio.Queue()
        self.thread_id: str | None = None
        self.turn_id: str | None = None
        self._reader_task: asyncio.Task | None = None
        self._session_initialized: bool = False
        self._tool_outputs: list[dict] = []
        self._native_history: list[dict] = []
        identity = (
            f"{getattr(spec, 'user_id', 'default')}:{getattr(spec, 'pvc_name', 'default')}"
            if spec else "default"
        )
        workspace_key = hashlib.sha256(identity.encode()).hexdigest()
        self.local_workspace_path = str(
            Path("/tmp/agui-harness/projects") / workspace_key
        )
        self.local_codex_home = str(
            Path("/tmp/agui-harness/codex-home") / workspace_key
        )

    async def start_session(self, spec) -> None:
        """Start a session with the given spec."""
        self.spec = spec
        self.native_session_ref = spec.native_session_ref
        Path(self.local_workspace_path).mkdir(parents=True, exist_ok=True)
        Path(self.local_codex_home).mkdir(parents=True, exist_ok=True)
        await self._restore_native_checkpoint()

        if self.rpc is None:
            self.rpc = JsonRpcProcess(
                spec, self.local_workspace_path, self.local_codex_home,
            )
            await self.rpc.start()

        # Initialize protocol exactly once per session
        if not self._session_initialized:
            await self.rpc.request("initialize", {
                "clientInfo": {"name": "agui-harness", "version": "0.1.0"},
                "capabilities": {"experimentalApi": True},
            })
            await self.rpc.notify("initialized", {})
            self._session_initialized = True

    def provider_config(self) -> dict:
        """Build provider configuration from the session spec."""
        if not self.spec:
            raise HarnessError("invalid_spec", "Session spec is required for provider config")
        if not self.spec.lease:
            raise HarnessError("missing_lease", "Credential lease is required for provider config")

        return {
            "model_provider": "openai-custom",
            "model_providers": {
                "openai-custom": {
                    "name": "OpenAI-compatible upstream",
                    "base_url": self.spec.lease.endpoint.rstrip("/") + "/v1",
                    "env_key": "OPENAI_API_KEY",
                    "wire_api": "responses",
                }
            }
        }

    def _rollout_path(self) -> Path | None:
        if not self.native_session_ref:
            return None
        matches = sorted(Path(self.local_codex_home).glob(
            f"sessions/**/rollout-*{self.native_session_ref}.jsonl"
        ))
        return matches[-1] if matches else None

    async def _commit_native_checkpoint(self) -> None:
        if self.session_store is None:
            return
        rollout = self._rollout_path()
        if rollout is None:
            raise HarnessError(
                "EXECUTION_UNKNOWN",
                "Codex rollout is unavailable for approval checkpoint",
                500,
            )
        lines = (await asyncio.to_thread(rollout.read_text)).splitlines()
        if not lines:
            raise HarnessError(
                "EXECUTION_UNKNOWN",
                "Codex rollout is empty",
                500,
            )
        await self.session_store.append(
            {
                "project_key": self.session_store.project_key,
                "session_id": self.native_session_ref,
            },
            [{
                "type": "codex_rollout",
                "uuid": "rollout",
                "path": rollout.relative_to(self.local_codex_home).as_posix(),
                "lines": lines,
            }],
        )

    async def _restore_native_checkpoint(self) -> None:
        if self.session_store is None or not self.native_session_ref:
            return
        entries = await self.session_store.load({
            "project_key": self.session_store.project_key,
            "session_id": self.native_session_ref,
        })
        if not entries:
            raise HarnessError(
                "EXECUTION_UNKNOWN",
                "No durable Codex rollout checkpoint is available",
                500,
            )
        checkpoint = entries[-1]
        relative = Path(checkpoint["path"])
        if relative.is_absolute() or ".." in relative.parts:
            raise ValueError("Invalid Codex rollout checkpoint path")
        rollout = Path(self.local_codex_home) / relative
        rollout.parent.mkdir(parents=True, exist_ok=True)
        lines = checkpoint["lines"]
        self._native_history = []
        for line in lines:
            entry = json.loads(line)
            if entry.get("type") == "response_item":
                self._native_history.append(entry["payload"])
        await asyncio.to_thread(rollout.write_text, "\n".join(lines) + "\n")

    async def record_tool_result(self, call: ToolCall, result: ToolResult) -> None:
        """Stage a durable external result for injection into resumed history."""
        content = result.content.get("content", result.content)
        output = {
            "type": "function_call_output",
            "call_id": call.id,
            "output": json.dumps(content, separators=(",", ":")),
        }
        self._tool_outputs = [
            item for item in self._tool_outputs if item["call_id"] != call.id
        ]
        self._tool_outputs.append(output)

    async def run(self, command: TurnCommand) -> AsyncIterator[EngineEvent]:
        """Run a shared PROMPT or CONTINUE command through app-server."""
        if command.kind == TurnKind.CONTINUE and not command.native_session_ref:
            raise HarnessError("INVALID_RESUME", "CONTINUE requires a native thread reference", 400)
        async for event in self.start_turn(StartRunCommand(
            run_id=command.turn_id,
            prompt=command.prompt,
            native_session_ref=command.native_session_ref,
        )):
            yield event

    async def start_turn(self, command) -> AsyncIterator[EngineEvent]:
        """Start a turn with the given command and yield events."""
        if not self.spec:
            raise HarnessError("invalid_spec", "Session spec is required to start a turn")

        # Apply the command checkpoint before creating the replacement process.
        if command.native_session_ref:
            self.native_session_ref = command.native_session_ref
            self.spec = replace(
                self.spec,
                native_session_ref=command.native_session_ref,
            )
        if not self._session_initialized:
            await self.start_session(self.spec)

        # Start or resume thread
        if self.native_session_ref:
            resume_params = {
                "threadId": self.native_session_ref,
                "approvalPolicy": "on-request",
                "approvalsReviewer": "user",
                "sandbox": "workspace-write",
                "cwd": self.local_workspace_path,
                "excludeTurns": False,
                "config": self.provider_config(),
                "model": self.spec.model,
            }
            if self._tool_outputs:
                if not self._native_history:
                    raise HarnessError(
                        "EXECUTION_UNKNOWN",
                        "Codex native history is unavailable for tool-result recovery",
                        500,
                    )
                resume_params["history"] = [
                    *self._native_history,
                    *self._tool_outputs,
                ]
            response = await self.rpc.request("thread/resume", resume_params)
        else:
            response = await self.rpc.request("thread/start", {
                "model": self.spec.model,
                "approvalPolicy": "on-request",
                "approvalsReviewer": "user",
                "sandbox": "workspace-write",
                "cwd": self.local_workspace_path,
                "config": self.provider_config(),
            })

        self.thread_id = response["thread"]["id"]
        self.native_session_ref = self.thread_id

        # Start turn
        turn_response = await self.rpc.request("turn/start", {
            "threadId": self.thread_id,
            "input": [{"type": "text", "text": command.prompt or CONTINUATION_PROMPT}],
            "approvalPolicy": "on-request",
            "sandboxPolicy": {
                "type": "workspaceWrite",
                "writableRoots": [self.local_workspace_path],
            },
        })
        self.turn_id = turn_response["turn"]["id"]
        self._tool_outputs.clear()

        # Start the reader task to process notifications
        self._reader_task = asyncio.create_task(self._process_notifications())

        # Yield events from the queue
        while True:
            event = await self.queue.get()
            if event is None:
                break
            yield event

    async def _process_notifications(self) -> None:
        """Process incoming JSON-RPC notifications and convert to EngineEvents."""
        try:
            if self.rpc:
                async for notification in self.rpc.read_notifications():
                    await self._convert_notification(notification)
        except (OSError, ValueError, TypeError, AttributeError, LookupError, asyncio.CancelledError) as error:
            await self.queue.put(EngineEvent("error", {
                "code": "ENGINE_ERROR",
                "message": f"Codex stream failed ({type(error).__name__})",
            }))
        finally:
            await self.queue.put(None)

    async def _convert_notification(self, notification: dict) -> None:
        """Convert a JSON-RPC notification to EngineEvents."""
        method = notification.get("method", "")
        params = notification.get("params", {})

        if method == "_internal_error":
            await self.queue.put(EngineEvent("error", {
                "code": "ENGINE_ERROR",
                "message": "Codex reader failed",
            }))

        elif method == "item/agentMessage/delta":
            # Text delta from the agent
            text = params.get("delta", "")
            if text:
                await self.queue.put(EngineEvent("text_delta", {"text": text}))

        elif method == "item/started":
            item = params.get("item", {})
            item_type = item.get("type")
            if item_type in {"commandExecution", "fileChange"}:
                await self.queue.put(EngineEvent("tool_call", {
                    "id": item["id"],
                    "name": "exec_command" if item_type == "commandExecution" else "file_change",
                    "input": {
                        key: item[key]
                        for key in ("command", "cwd", "changes")
                        if key in item
                    },
                }))

        elif method == "item/completed":
            item = params.get("item", {})
            item_type = item.get("type")
            if item_type in {"commandExecution", "fileChange"}:
                exit_code = item.get("exitCode")
                await self.queue.put(EngineEvent("tool_result", {
                    "id": item["id"],
                    "content": item.get("aggregatedOutput") or "",
                    "is_error": exit_code not in (None, 0),
                }))

        elif method == "turn/completed":
            turn = params.get("turn", {})
            await self.queue.put(EngineEvent("session_ref", {
                "reference": self.native_session_ref,
            }))
            if turn.get("error") or turn.get("status") in {"failed", "cancelled"}:
                await self.queue.put(EngineEvent("error", {
                    "code": "ENGINE_ERROR",
                    "message": f"Codex turn ended with status {turn.get('status', 'failed')}",
                }))
            else:
                await self.queue.put(EngineEvent("completed"))

        elif method in ("item/commandExecution/requestApproval", "item/fileChange/requestApproval"):
            request_id = notification.get("id", params.get("id"))
            if request_id is not None:
                interrupt_id = f"{self.thread_id}:{request_id}" if self.thread_id else str(request_id)
                tool_call_id = params.get("itemId", interrupt_id)
                self.pending[interrupt_id] = request_id
                await self._commit_native_checkpoint()
                await self.queue.put(EngineEvent("approval_requested", {
                    "interrupt_id": interrupt_id,
                    "engine_ref": str(request_id),
                    "tool_call": {
                        "id": tool_call_id,
                        "name": "exec_command" if method.startswith("item/commandExecution/") else "file_change",
                        "input": {
                            key: params[key]
                            for key in ("command", "cwd", "reason", "changes")
                            if key in params
                        },
                    },
                }))

    async def resolve_approval(self, run_id: str, decisions) -> AsyncIterator[EngineEvent]:
        """Resolve approval decisions and yield events."""
        for decision in decisions:
            interrupt_id = decision.interrupt_id
            if interrupt_id not in self.pending:
                continue

            # Remove from pending exactly once
            request_id = self.pending.pop(interrupt_id)

            if decision.status == "cancelled":
                # Cancel the whole turn
                await self.rpc.respond(request_id, {"decision": "cancel"})
                if self.thread_id and self.turn_id:
                    await self.rpc.notify("turn/interrupt", {
                        "threadId": self.thread_id,
                        "turnId": self.turn_id,
                    })
            elif decision.approved:
                await self.rpc.respond(request_id, {"decision": "accept"})
            else:
                await self.rpc.respond(request_id, {"decision": "decline"})

        # Continue processing from the queue if reader is still active
        if self._reader_task and not self._reader_task.done():
            while True:
                event = await self.queue.get()
                if event is None:
                    break
                yield event

    async def cancel(self, run_id: str) -> None:
        """Cancel the specified run."""
        if self.thread_id and self.turn_id and self.rpc:
            await self.rpc.notify("turn/interrupt", {
                "threadId": self.thread_id,
                "turnId": self.turn_id,
            })

        # Clear pending approvals
        self.pending.clear()

    async def close(self) -> None:
        """Close the driver and clean up resources."""
        # Cancel the reader task if it's running
        if self._reader_task and not self._reader_task.done():
            self._reader_task.cancel()
            with contextlib.suppress(TimeoutError, asyncio.CancelledError):
                await asyncio.wait_for(self._reader_task, timeout=5.0)

        # Clear pending approvals
        self.pending.clear()

        # Reset session state
        self._session_initialized = False

        # Close the RPC process
        if self.rpc:
            await self.rpc.close()
        if self.session_store is not None:
            await self.session_store.close()
