import asyncio
import contextlib
import copy
import os
import re
import shlex
import signal
from collections import defaultdict
from pathlib import Path
from typing import Any


class SandboxError(ValueError):
    """An input error whose message is safe to return to the Harness."""


class SandboxService:
    def __init__(
        self,
        workspace: Path,
        *,
        max_output: int = 64_000,
        max_file_size: int = 1_000_000,
        bash_timeout: int = 120,
        result_store=None,
    ) -> None:
        self.workspace = workspace.resolve()
        self.workspace.mkdir(parents=True, exist_ok=True)
        self.max_output = max_output
        self.max_file_size = max_file_size
        self.bash_timeout = bash_timeout
        self.results: dict[str, dict[str, Any]] = {}
        self.processes: dict[str, asyncio.subprocess.Process] = {}
        self.cancelled: set[str] = set()
        self.result_store = result_store
        self.locks: defaultdict[str, asyncio.Lock] = defaultdict(asyncio.Lock)

    async def execute(self, tool: str, input: dict[str, Any], idempotency_key: str) -> dict[str, Any]:
        if not idempotency_key:
            return self._error("idempotency_key is required")
        async with self.locks[idempotency_key]:
            if self.result_store is not None:
                stored = await self.result_store.get(idempotency_key)
                if stored is not None:
                    return copy.deepcopy(stored)
            if idempotency_key in self.results:
                return copy.deepcopy(self.results[idempotency_key])
            if idempotency_key in self.cancelled:
                result = self._error("command cancelled")
                self.results[idempotency_key] = result
                return copy.deepcopy(result)
            try:
                result = await self._dispatch(tool, dict(input), idempotency_key)
            except SandboxError as error:
                result = self._error(str(error))
            except (OSError, UnicodeError, re.error):
                result = self._error("tool execution failed")
            except Exception:  # noqa: BLE001 - do not expose host paths or traceback through tool results
                result = self._error("tool execution failed")
            self.results[idempotency_key] = result
            if self.result_store is not None:
                await self.result_store.put(idempotency_key, copy.deepcopy(result))
            return copy.deepcopy(result)

    async def cancel(self, idempotency_key: str) -> bool:
        self.cancelled.add(idempotency_key)
        process = self.processes.get(idempotency_key)
        if process is None or process.returncode is not None:
            return False
        self._kill(process)
        return True

    async def _dispatch(self, tool: str, input: dict[str, Any], key: str) -> dict[str, Any]:
        if tool == "read":
            return await self._read(input)
        if tool == "write":
            return await self._write(input)
        if tool == "edit":
            return await self._edit(input)
        if tool == "glob":
            return await self._glob(input)
        if tool == "grep":
            return await self._grep(input)
        if tool == "bash":
            return await self._bash(input, key)
        if tool == "exec_command":
            command = input.get("command", input.get("cmd"))
            if isinstance(command, list):
                if not all(isinstance(part, str) for part in command):
                    raise SandboxError("command arguments must be strings")
                command = shlex.join(command)
            return await self._bash({**input, "command": command}, key)
        raise SandboxError("unsupported tool")

    def _path(self, value: Any) -> Path:
        if not isinstance(value, str) or not value:
            raise SandboxError("workspace path is required")
        path = Path(value)
        if path.is_absolute() or ".." in path.parts:
            raise SandboxError("path must stay within the workspace")
        candidate = (self.workspace / path).resolve()
        try:
            candidate.relative_to(self.workspace)
        except ValueError:
            raise SandboxError("path must stay within the workspace") from None
        return candidate

    def _text(self, path: Path) -> str:
        if path.stat().st_size > self.max_file_size:
            raise SandboxError("file exceeds the size limit")
        return path.read_text(errors="replace")

    def _result(self, text: str, *, is_error: bool = False) -> dict[str, Any]:
        if len(text) > self.max_output:
            text = text[: self.max_output] + "\n...[truncated]"
        return {"content": [{"type": "text", "text": text}], "is_error": is_error}

    def _error(self, message: str) -> dict[str, Any]:
        return self._result(message, is_error=True)

    async def _read(self, input: dict[str, Any]) -> dict[str, Any]:
        path = self._path(input.get("file_path"))
        text = await asyncio.to_thread(self._text, path)
        offset = input.get("offset", 0)
        limit = input.get("limit", 2000)
        if not isinstance(offset, int) or offset < 0 or not isinstance(limit, int) or limit < 1:
            raise SandboxError("invalid read offset or limit")
        lines = text.splitlines(keepends=True)
        return self._result("".join(lines[offset : offset + limit]))

    async def _write(self, input: dict[str, Any]) -> dict[str, Any]:
        path = self._path(input.get("file_path"))
        content = input.get("content")
        if not isinstance(content, str):
            raise SandboxError("content must be a string")
        path.parent.mkdir(parents=True, exist_ok=True)
        await asyncio.to_thread(path.write_text, content)
        return self._result(f"wrote {input['file_path']}")

    async def _edit(self, input: dict[str, Any]) -> dict[str, Any]:
        path = self._path(input.get("file_path"))
        old = input.get("old_string")
        new = input.get("new_string")
        if not isinstance(old, str) or not old or not isinstance(new, str):
            raise SandboxError("old_string and new_string must be strings")
        text = await asyncio.to_thread(self._text, path)
        if old not in text:
            raise SandboxError("old_string was not found")
        if not input.get("replace_all", False) and text.count(old) != 1:
            raise SandboxError("old_string is not unique")
        updated = text.replace(old, new) if input.get("replace_all", False) else text.replace(old, new, 1)
        await asyncio.to_thread(path.write_text, updated)
        return self._result(f"edited {input['file_path']}")

    async def _glob(self, input: dict[str, Any]) -> dict[str, Any]:
        pattern = input.get("pattern")
        if not isinstance(pattern, str) or not pattern or Path(pattern).is_absolute() or ".." in Path(pattern).parts:
            raise SandboxError("invalid glob pattern")
        base = self._path(input["path"]) if input.get("path") else self.workspace

        def collect() -> str:
            paths = []
            for candidate in base.glob(pattern):
                resolved = candidate.resolve()
                if resolved.is_relative_to(self.workspace):
                    paths.append(resolved.relative_to(self.workspace).as_posix())
                if len(paths) >= 200:
                    break
            return "\n".join(sorted(paths))

        return self._result(await asyncio.to_thread(collect))

    async def _grep(self, input: dict[str, Any]) -> dict[str, Any]:
        try:
            pattern = re.compile(input.get("pattern", ""))
        except (re.error, TypeError):
            raise SandboxError("invalid grep pattern") from None
        base = self._path(input["path"]) if input.get("path") else self.workspace
        mode = input.get("output_mode", "content")
        glob_pattern = input.get("glob", "*")

        def search() -> str:
            candidates = [base] if base.is_file() else base.rglob(glob_pattern)
            content_lines: list[str] = []
            files: list[str] = []
            counts: list[str] = []
            for path in candidates:
                if not path.is_file() or path.stat().st_size > self.max_file_size:
                    continue
                resolved = path.resolve()
                if not resolved.is_relative_to(self.workspace):
                    continue
                try:
                    text = resolved.read_text(errors="replace")
                except OSError:
                    continue
                if "\x00" in text:
                    continue
                matches = list(pattern.finditer(text))
                if not matches:
                    continue
                relative = resolved.relative_to(self.workspace).as_posix()
                files.append(relative)
                counts.append(f"{relative}:{len(matches)}")
                for number, line in enumerate(text.splitlines(), 1):
                    if pattern.search(line):
                        content_lines.append(f"{relative}:{number}:{line}")
                    if len(content_lines) >= 200:
                        break
                if len(content_lines) >= 200:
                    break
            if mode == "files_with_matches":
                return "\n".join(files[:200])
            if mode == "count":
                return "\n".join(counts[:200])
            if mode != "content":
                raise SandboxError("invalid grep output_mode")
            return "\n".join(content_lines)

        return self._result(await asyncio.to_thread(search))

    def _kill(self, process: asyncio.subprocess.Process) -> None:
        with contextlib.suppress(ProcessLookupError):
            os.killpg(process.pid, signal.SIGKILL)

    async def _bash(self, input: dict[str, Any], key: str) -> dict[str, Any]:
        command = input.get("command")
        if not isinstance(command, str) or not command:
            raise SandboxError("command is required")
        timeout = input.get("timeout", self.bash_timeout)
        if not isinstance(timeout, int) or not 1 <= timeout <= 600:
            raise SandboxError("timeout must be between 1 and 600 seconds")
        process = await asyncio.create_subprocess_shell(
            command,
            cwd=self.workspace,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.STDOUT,
            start_new_session=True,
            env={
                "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
                "HOME": str(self.workspace),
                "LANG": "C.UTF-8",
                "PYTHONUNBUFFERED": "1",
            },
        )
        self.processes[key] = process
        try:
            output, _ = await asyncio.wait_for(process.communicate(), timeout=timeout)
            text = output.decode(errors="replace")
            if key in self.cancelled:
                return self._error("command cancelled")
            if process.returncode != 0:
                return self._result(text or f"command exited with status {process.returncode}", is_error=True)
            return self._result(text)
        except TimeoutError:
            self._kill(process)
            await process.communicate()
            return self._error("command timed out")
        except asyncio.CancelledError:
            self._kill(process)
            await process.communicate()
            raise
        finally:
            self.processes.pop(key, None)
