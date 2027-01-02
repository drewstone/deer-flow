"""DeerFlow ``Sandbox`` adapter for one running Tangle sandbox.

Commands and files go through the published ``tangle-sandbox`` client:
``SandboxInstance.exec``, ``read``, ``write``, and ``box.fs`` for bytes,
stat, mkdir, and download. Directory listing and search reuse DeerFlow's
shared remote ``find`` / ``grep`` helpers.

The Python SDK download returns the whole file. This adapter checks
``fs.stat`` before the download and checks the returned length again.
``TODO``: ``tangle-sandbox`` 0.2.1 has no streaming download and no
``max_bytes`` argument, so a file that grows between those checks can
still be read in full before the size error is raised.
"""

from __future__ import annotations

import errno
import logging
import posixpath
import re
import shlex
import threading
from typing import Any

from deerflow.config.paths import VIRTUAL_PATH_PREFIX
from deerflow.sandbox.download import DEFAULT_DOWNLOAD_LIMIT as _MAX_DOWNLOAD_SIZE
from deerflow.sandbox.download import download_limit
from deerflow.sandbox.read_failure import ReadFailureText
from deerflow.sandbox.read_file_contract import split_file_lines
from deerflow.sandbox.remote_list_dir import parse_remote_list_dir_output, remote_list_dir_command
from deerflow.sandbox.remote_search import parse_remote_search_output, remote_search_command
from deerflow.sandbox.sandbox import CommandOutput, Sandbox, _validate_extra_env
from deerflow.sandbox.search import GrepMatch, is_user_data_path, path_matches, should_ignore_path_under_root, truncate_line

logger = logging.getLogger(__name__)

DEFAULT_TANGLE_HOME_DIR = "/home/agent"
DEFAULT_COMMAND_TIMEOUT = 600.0
# tangle-sandbox 0.2.1: Python box.exec waits at most 600s. Longer or untimed
# commands use box.process.spawn, then logs() and wait().
EXEC_WAIT_LIMIT_SECONDS = 600.0
_HELPER_TIMEOUT_SECONDS = 120.0


class TangleSandbox(Sandbox):
    """One DeerFlow sandbox backed by a Tangle ``SandboxInstance``."""

    persistent_shell_sessions = False
    marks_read_failures = True

    def __init__(
        self,
        id: str,
        box: Any,
        *,
        default_env: dict[str, str] | None = None,
        home_dir: str = DEFAULT_TANGLE_HOME_DIR,
        skills_path: str = "/mnt/skills",
        command_timeout: float = DEFAULT_COMMAND_TIMEOUT,
    ) -> None:
        super().__init__(id)
        self._box = box
        self._default_env = dict(default_env or {})
        self._home_dir = home_dir.rstrip("/") or "/"
        self._skills_path = skills_path.rstrip("/") or "/mnt/skills"
        self._command_timeout = command_timeout
        self._lock = threading.Lock()
        self._write_lock = threading.Lock()
        self._closed = False

    @property
    def remote_id(self) -> str:
        return str(self._box.id)

    @property
    def is_closed(self) -> bool:
        with self._lock:
            return self._closed

    @property
    def artifact_root(self) -> str:
        return self._home_dir

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            box = self._box
        box.delete()
        with self._lock:
            self._closed = True

    def ping(self) -> bool:
        try:
            output = self.execute_command("echo ok", timeout=10)
        except Exception:
            logger.warning("Tangle sandbox %s health check failed", self.id, exc_info=True)
            return False
        lines = str(output).splitlines()
        return "ok" in lines and getattr(output, "exit_code", 0) == 0

    @staticmethod
    def _guard_traversal(path: str) -> str:
        if not path:
            raise ValueError("path must be a non-empty string")
        normalized = path.replace("\\", "/")
        for segment in normalized.split("/"):
            if segment == "..":
                raise PermissionError(f"Access denied: path traversal detected in '{path}'")
        return normalized

    def _resolve_path(self, path: str) -> str:
        normalized = self._guard_traversal(path)
        if normalized == VIRTUAL_PATH_PREFIX or normalized.startswith(f"{VIRTUAL_PATH_PREFIX}/"):
            tail = normalized[len(VIRTUAL_PATH_PREFIX) :].lstrip("/")
            return f"{self._home_dir}/{tail}".rstrip("/") if tail else self._home_dir
        if normalized == "/mnt/skills" or normalized.startswith("/mnt/skills/"):
            tail = normalized[len("/mnt/skills") :].lstrip("/")
            return f"{self._skills_path}/{tail}".rstrip("/") if tail else self._skills_path
        return normalized

    def _fs_path(self, path: str) -> str:
        """Map a DeerFlow path onto a path the 0.2.1 file API accepts.

        ``box.fs`` calls are limited to ``/home/agent``. ``/mnt/user-data`` and
        ``/mnt/skills`` are rewritten under that home. A path that is still
        outside ``/home/agent`` after remapping is refused here instead of
        being sent to the file API.
        """
        resolved = self._resolve_path(path)
        if resolved == DEFAULT_TANGLE_HOME_DIR or resolved.startswith(f"{DEFAULT_TANGLE_HOME_DIR}/"):
            return resolved
        raise PermissionError(f"Access denied: Tangle file APIs only accept paths under '{DEFAULT_TANGLE_HOME_DIR}': '{path}'")

    def _virtual_path(self, resolved: str) -> str:
        if resolved == self._home_dir:
            return VIRTUAL_PATH_PREFIX
        if resolved.startswith(f"{self._home_dir}/"):
            return f"{VIRTUAL_PATH_PREFIX}/{resolved[len(self._home_dir) :].lstrip('/')}"
        if resolved == self._skills_path:
            return "/mnt/skills"
        if resolved.startswith(f"{self._skills_path}/"):
            return f"/mnt/skills/{resolved[len(self._skills_path) :].lstrip('/')}"
        return resolved

    def resolve_access_control_path(self, path: str) -> str:
        return self._resolve_path(path)

    def _require_open(self) -> Any:
        with self._lock:
            if self._closed:
                raise RuntimeError("sandbox has been closed")
            return self._box

    def _exec(self, command: str, *, env: dict[str, str] | None = None, timeout: float | None = None) -> Any:
        box = self._require_open()
        timeout_s = self._command_timeout if timeout is None else timeout
        if timeout is None or timeout_s > EXEC_WAIT_LIMIT_SECONDS:
            return self._exec_via_process(box, command, env=env, timeout_s=None if timeout is None else timeout_s)
        timeout_ms = max(1, min(int(timeout_s * 1000), int(EXEC_WAIT_LIMIT_SECONDS * 1000)))
        return box.exec(command, env=env, timeout_ms=timeout_ms)

    def _exec_via_process(self, box: Any, command: str, *, env: dict[str, str] | None, timeout_s: float | None) -> Any:
        timeout_ms = None if timeout_s is None else max(1, int(timeout_s * 1000))
        process = box.process.spawn(command, env=env, timeout_ms=timeout_ms)
        stdout_parts: list[str] = []
        stderr_parts: list[str] = []
        try:
            for entry in process.logs():
                if entry.type == "stdout":
                    stdout_parts.append(entry.data)
                elif entry.type == "stderr":
                    stderr_parts.append(entry.data)
            exit_code = process.wait()
        except Exception:
            try:
                process.kill("SIGKILL", tree=True)
            except Exception:
                logger.warning("Could not kill Tangle process %s after a failed wait", process.pid, exc_info=True)
            raise
        return _ProcessResult(exit_code=int(exit_code), stdout="".join(stdout_parts), stderr="".join(stderr_parts))

    def execute_command(
        self,
        command: str,
        env: dict[str, str] | None = None,
        timeout: float | None = None,
    ) -> str:
        _validate_extra_env(env)
        if self.is_closed:
            return CommandOutput("Error: sandbox has been closed", 1)
        merged_env = {**self._default_env, **(env or {})} or None
        try:
            result = self._exec(command, env=merged_env, timeout=timeout)
        except Exception as exc:
            if _is_timeout(exc):
                return CommandOutput("Error: command timed out", 124)
            logger.error("Failed to execute command in Tangle sandbox %s: %s", self.id, exc)
            return CommandOutput(f"Error: {exc}", 1)

        output = result.stdout or ""
        if result.stderr:
            output = f"{output}\n{result.stderr}" if output else result.stderr
        exit_code = int(result.exit_code)
        if exit_code != 0:
            output = f"{output}\nExit Code: {exit_code}" if output else f"Command exited with code {exit_code}"
        return CommandOutput(output if output else "(no output)", exit_code)

    def read_file(
        self,
        path: str,
        start_line: int | None = None,
        end_line: int | None = None,
    ) -> str:
        resolved = self._fs_path(path)
        try:
            data = self._download_bytes(resolved, path, max_bytes=_MAX_DOWNLOAD_SIZE)
            content = data.decode("utf-8")
        except UnicodeDecodeError:
            raise
        except Exception as exc:
            logger.error("read_file %s failed: %s", path, exc)
            return ReadFailureText(f"Error: {exc}")
        if start_line is None and end_line is None:
            return content
        lines = split_file_lines(content or "")
        start = max(start_line or 1, 1)
        end = max(end_line, 0) if end_line is not None else len(lines)
        return "\n".join(lines[start - 1 : end])

    def write_file(self, path: str, content: str, append: bool = False) -> None:
        self._write_bytes(self._fs_path(path), content.encode("utf-8"), append=append)

    def update_file(self, path: str, content: bytes) -> None:
        self._write_bytes(self._fs_path(path), content, append=False)

    def _write_bytes(self, resolved: str, data: bytes, *, append: bool) -> None:
        box = self._require_open()
        parent = posixpath.dirname(resolved)
        if parent:
            box.fs.mkdir(parent, recursive=True)
        if not append:
            box.fs.upload_data(resolved, data)
            return
        with self._write_lock:
            try:
                existing = self._download_bytes(resolved, resolved, max_bytes=_MAX_DOWNLOAD_SIZE)
            except FileNotFoundError:
                existing = b""
            except Exception as exc:
                if _is_not_found(exc):
                    existing = b""
                else:
                    raise
            box.fs.upload_data(resolved, existing + data)

    def download_file(self, path: str, *, max_bytes: int | None = None) -> bytes:
        limit = download_limit(max_bytes, _MAX_DOWNLOAD_SIZE)
        normalized = self._guard_traversal(path)
        stripped = normalized.lstrip("/")
        allowed = VIRTUAL_PATH_PREFIX.lstrip("/")
        if stripped != allowed and not stripped.startswith(f"{allowed}/"):
            raise PermissionError(f"Access denied: path must be under '{VIRTUAL_PATH_PREFIX}': '{path}'")
        return self._download_bytes(self._fs_path(path), path, max_bytes=limit)

    def _download_bytes(self, resolved: str, display_path: str, *, max_bytes: int) -> bytes:
        box = self._require_open()
        try:
            info = box.fs.stat(resolved)
        except Exception as exc:
            if _is_not_found(exc):
                raise OSError(f"cannot read '{display_path}' from sandbox: {exc}") from exc
            raise
        if getattr(info, "is_dir", False):
            raise OSError(f"cannot read '{display_path}' from sandbox: path is a directory")
        size = getattr(info, "size", None)
        if isinstance(size, int) and size > max_bytes:
            raise OSError(errno.EFBIG, f"File exceeds maximum download size of {max_bytes} bytes", display_path)
        try:
            data = box.fs.download(resolved)
        except Exception as exc:
            if _is_not_found(exc):
                raise OSError(f"cannot read '{display_path}' from sandbox: {exc}") from exc
            raise OSError(f"cannot read '{display_path}' from sandbox: {exc}") from exc
        if not isinstance(data, (bytes, bytearray)):
            raise OSError(f"cannot read '{display_path}' from sandbox: download did not return bytes")
        payload = bytes(data)
        if len(payload) > max_bytes:
            raise OSError(errno.EFBIG, f"File exceeds maximum download size of {max_bytes} bytes", display_path)
        return payload

    def list_dir(self, path: str, max_depth: int = 2) -> list[str]:
        user_data = is_user_data_path(path)
        resolved = self._resolve_path(path)
        result = self._exec(remote_list_dir_command(resolved, max_depth, user_data=user_data), timeout=_HELPER_TIMEOUT_SECONDS)
        entries = parse_remote_list_dir_output(
            result.stdout or "",
            resolved,
            pipeline_exit_code=getattr(result, "exit_code", None),
            user_data=user_data,
        )
        return [self._virtual_path(line) for line in entries]

    def glob(
        self,
        path: str,
        pattern: str,
        *,
        include_dirs: bool = False,
        max_results: int = 200,
    ) -> tuple[list[str], bool]:
        user_data = is_user_data_path(path)
        resolved = self._resolve_path(path)
        types = ("f", "d") if include_dirs else ("f",)
        type_expr = " -o ".join(f"-type {t}" for t in types)
        hard_limit = max(max_results * 4, max_results + 50)
        search = f"find -H {shlex.quote(resolved)} \\( {type_expr} \\) -print 2>/dev/null"
        result = self._exec(remote_search_command(search, resolved, limit=hard_limit), timeout=_HELPER_TIMEOUT_SECONDS)
        output = parse_remote_search_output(result.stdout, resolved, tool="find", limit=hard_limit)

        matches: list[str] = []
        root = resolved.rstrip("/") or "/"
        root_prefix = root if root == "/" else f"{root}/"
        for entry in output.text.split("\n"):
            if not entry or (entry != root and not entry.startswith(root_prefix)):
                continue
            if should_ignore_path_under_root(entry, root, glob=pattern, user_data=user_data):
                continue
            rel_path = entry[len(root) :].lstrip("/")
            if not rel_path:
                continue
            if path_matches(pattern, rel_path):
                matches.append(self._virtual_path(entry))
                if len(matches) > max_results:
                    return matches[:max_results], True
        return matches, output.truncated

    def grep(
        self,
        path: str,
        pattern: str,
        *,
        glob: str | None = None,
        literal: bool = False,
        case_sensitive: bool = False,
        max_results: int = 100,
    ) -> tuple[list[GrepMatch], bool]:
        if not literal:
            re.compile(pattern, 0 if case_sensitive else re.IGNORECASE)

        user_data = is_user_data_path(path)
        resolved = self._resolve_path(path)
        flags = ["-r", "-H", "-n", "-I"]
        if not case_sensitive:
            flags.append("-i")
        flags.append("-F" if literal else "-E")
        total_cap = max(max_results * 4, max_results + 50)
        search = "grep " + " ".join(flags) + f" -e {shlex.quote(pattern)} {shlex.quote(resolved)} 2>/dev/null"
        result = self._exec(remote_search_command(search, resolved, limit=total_cap), timeout=_HELPER_TIMEOUT_SECONDS)
        output = parse_remote_search_output(result.stdout, resolved, tool="grep", limit=total_cap)

        root = resolved.rstrip("/") or "/"
        root_prefix = root if root == "/" else f"{root}/"
        matches: list[GrepMatch] = []
        for raw in output.text.split("\n"):
            try:
                file_path, line_no_str, line_text = raw.split(":", 2)
            except ValueError:
                continue
            try:
                line_number = int(line_no_str)
            except ValueError:
                continue
            if should_ignore_path_under_root(file_path, root, glob=glob, user_data=user_data):
                continue
            if glob is not None:
                if file_path != root and not file_path.startswith(root_prefix):
                    continue
                rel_path = posixpath.basename(file_path) if file_path == root else file_path[len(root) :].lstrip("/")
                if not path_matches(glob, rel_path):
                    continue
            matches.append(GrepMatch(path=self._virtual_path(file_path), line_number=line_number, line=truncate_line(line_text)))
            if len(matches) > max_results:
                return matches[:max_results], True
        return matches, output.truncated


class _ProcessResult:
    def __init__(self, *, exit_code: int, stdout: str, stderr: str) -> None:
        self.exit_code = exit_code
        self.stdout = stdout
        self.stderr = stderr


def _is_timeout(error: BaseException) -> bool:
    names = {cls.__name__ for cls in type(error).__mro__}
    return "TimeoutError" in names or "timed out" in str(error).lower()


def _is_not_found(error: BaseException) -> bool:
    if isinstance(error, FileNotFoundError):
        return True
    code = getattr(error, "code", None)
    status = getattr(error, "status", None)
    return code in {"NOT_FOUND", "FILE_NOT_FOUND"} or status == 404
