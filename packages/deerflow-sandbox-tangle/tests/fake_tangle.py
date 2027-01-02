"""HTTP fake for the documented Tangle Sandbox routes used by this provider.

The real ``tangle_sandbox.Sandbox`` client talks to this transport. Commands
run with the host bash after sandbox paths are rewritten into a temporary
directory, so the SDK request and response shapes stay on the production path.
"""

from __future__ import annotations

import hashlib
import json
import os
import stat
import subprocess
import threading
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import unquote

import httpx

HOME = "/home/agent"
SKILLS = "/home/agent/skills"


class FakeTangleAPI:
    def __init__(self, root: Path) -> None:
        self.root = root
        self.sandboxes: dict[str, dict[str, Any]] = {}
        self.uploads: dict[str, dict[str, Any]] = {}
        self.processes: dict[tuple[str, int], dict[str, Any]] = {}
        self._next_pid = 100
        self.requests: list[tuple[str, str]] = []
        self.spawn_bodies: list[dict[str, Any]] = []
        self._lock = threading.Lock()
        self.root.mkdir(parents=True, exist_ok=True)

    def handler(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        self.requests.append((request.method, path))
        if request.method == "POST" and path == "/v1/sandboxes":
            return self._create(request)
        parts = path.strip("/").split("/")
        if len(parts) >= 3 and parts[0] == "v1" and parts[1] == "sandboxes":
            sandbox_id = parts[2]
            if request.method == "GET" and len(parts) == 3:
                return self._get(sandbox_id)
            if request.method == "DELETE" and len(parts) == 3:
                return self._delete(sandbox_id)
            if len(parts) >= 5 and parts[3] == "runtime":
                return self._runtime(sandbox_id, "/" + "/".join(parts[4:]), request)
        return httpx.Response(404, json={"code": "NOT_FOUND", "message": path})

    def _create(self, request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode() or "{}")
        sandbox_id = f"sbx_{uuid.uuid4().hex[:12]}"
        fs_root = self.root / sandbox_id
        (fs_root / "home" / "agent").mkdir(parents=True)
        with self._lock:
            self.sandboxes[sandbox_id] = {"id": sandbox_id, "status": "running", "name": body.get("name"), "body": body, "fs": fs_root}
        return httpx.Response(200, json={"id": sandbox_id, "status": "running", "name": body.get("name")})

    def _get(self, sandbox_id: str) -> httpx.Response:
        sandbox = self.sandboxes.get(sandbox_id)
        if sandbox is None or sandbox["status"] == "deleted":
            return httpx.Response(404, json={"code": "NOT_FOUND"})
        return httpx.Response(200, json={"id": sandbox_id, "status": sandbox["status"], "name": sandbox.get("name")})

    def _delete(self, sandbox_id: str) -> httpx.Response:
        sandbox = self.sandboxes.get(sandbox_id)
        if sandbox is None:
            return httpx.Response(200, json={"outcome": "already_absent"})
        sandbox["status"] = "deleted"
        return httpx.Response(200, json={"outcome": "destroyed"})

    def _runtime(self, sandbox_id: str, runtime_path: str, request: httpx.Request) -> httpx.Response:
        sandbox = self.sandboxes.get(sandbox_id)
        if sandbox is None or sandbox["status"] != "running":
            return httpx.Response(409, json={"code": "INVALID_STATE"})
        if request.method == "POST" and runtime_path == "/process/spawn":
            return self._spawn(sandbox_id, sandbox, request)
        if runtime_path.startswith("/process/") and runtime_path != "/process/spawn":
            return self._process(sandbox_id, runtime_path, request)
        if request.method == "POST" and runtime_path == "/files/read":
            return self._read(sandbox, request)
        if request.method == "POST" and runtime_path == "/files/write":
            return self._write(sandbox, request)
        if request.method == "GET" and runtime_path.startswith("/fs/list/"):
            return self._list(sandbox, runtime_path[len("/fs/list/") :])
        if request.method == "GET" and runtime_path.startswith("/fs/stat/"):
            return self._stat(sandbox, runtime_path[len("/fs/stat/") :])
        if request.method == "POST" and runtime_path.startswith("/fs/mkdir/"):
            return self._mkdir(sandbox, runtime_path[len("/fs/mkdir/") :])
        if request.method == "GET" and runtime_path.startswith("/fs/download/"):
            return self._download(sandbox, runtime_path[len("/fs/download/") :])
        if request.method == "POST" and runtime_path == "/fs/upload-session":
            return self._upload_start(sandbox, request)
        if runtime_path.startswith("/fs/upload-session/"):
            return self._upload_rest(sandbox, runtime_path, request)
        return httpx.Response(404, json={"code": "NOT_FOUND", "message": runtime_path})

    def _host_path(self, sandbox: dict[str, Any], remote: str) -> Path:
        decoded = unquote(remote)
        if not decoded.startswith("/"):
            decoded = f"{HOME}/{decoded}"
        # tangle-sandbox 0.2.1 file calls are limited to /home/agent. The
        # provider must remap /mnt/user-data and /mnt/skills before it calls fs.
        if decoded != HOME and not decoded.startswith(f"{HOME}/"):
            raise PermissionError(decoded)
        relative = decoded.lstrip("/")
        target = (sandbox["fs"] / relative).resolve()
        root = sandbox["fs"].resolve()
        if target != root and root not in target.parents:
            raise PermissionError(decoded)
        return target

    def _run_script(self, sandbox: dict[str, Any], body: dict[str, Any]) -> tuple[int, str]:
        args = body.get("args") or []
        script = args[1] if len(args) > 1 else ""
        env = os.environ.copy()
        env.update({str(k): str(v) for k, v in (body.get("env") or {}).items()})
        host_home = str(sandbox["fs"] / "home" / "agent")
        host_skills = str(sandbox["fs"] / "home" / "agent" / "skills")
        rewritten = script.replace("/mnt/user-data", host_home).replace("/mnt/skills", host_skills).replace("/home/agent", host_home)
        timeout = max(1, int(body.get("timeoutMs") or 30000) / 1000)
        try:
            completed = subprocess.run(
                ["bash", "-c", rewritten],
                capture_output=True,
                text=True,
                timeout=timeout,
                env=env,
                cwd=sandbox["fs"] / "home" / "agent",
            )
            stdout = (completed.stdout or "") + (completed.stderr or "")
            exit_code = completed.returncode
        except subprocess.TimeoutExpired as exc:
            stdout = (exc.stdout or "") if isinstance(exc.stdout, str) else ""
            exit_code = 124
        stdout = stdout.replace(host_skills, "/mnt/skills").replace(host_home, "/home/agent")
        return exit_code, stdout

    def _spawn(self, sandbox_id: str, sandbox: dict[str, Any], request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode() or "{}")
        self.spawn_bodies.append(body)
        exit_code, stdout = self._run_script(sandbox, body)
        if body.get("blocking", True):
            return httpx.Response(200, json={"success": True, "data": {"exitCode": exit_code, "stdout": stdout, "stderr": ""}})
        with self._lock:
            self._next_pid += 1
            pid = self._next_pid
            now = datetime.now(UTC).isoformat().replace("+00:00", "Z")
            self.processes[(sandbox_id, pid)] = {
                "pid": pid,
                "command": "bash",
                "running": False,
                "exitCode": exit_code,
                "startedAt": now,
                "exitedAt": now,
                "stdout": stdout,
            }
        return httpx.Response(200, json={"success": True, "data": {"pid": pid, "command": "bash"}})

    def _process(self, sandbox_id: str, runtime_path: str, request: httpx.Request) -> httpx.Response:
        parts = runtime_path.strip("/").split("/")
        if len(parts) < 2 or not parts[1].isdigit():
            return httpx.Response(404, json={"code": "NOT_FOUND", "message": runtime_path})
        pid = int(parts[1])
        process = self.processes.get((sandbox_id, pid))
        if process is None:
            return httpx.Response(404, json={"code": "NOT_FOUND"})
        if request.method == "GET" and len(parts) == 2:
            return httpx.Response(
                200,
                json={
                    "success": True,
                    "data": {
                        "pid": process["pid"],
                        "command": process["command"],
                        "running": process["running"],
                        "exitCode": process["exitCode"],
                        "startedAt": process["startedAt"],
                        "exitedAt": process["exitedAt"],
                    },
                },
            )
        if request.method == "GET" and len(parts) == 3 and parts[2] == "logs":
            stamp = 1
            frames = [
                f"event: stdout\ndata: {json.dumps({'data': process['stdout'], 'timestamp': stamp})}\n",
                f"event: exit\ndata: {json.dumps({'timestamp': stamp, 'exitCode': process['exitCode']})}\n",
            ]
            return httpx.Response(200, content="\n".join(frames) + "\n", headers={"content-type": "text/event-stream"})
        if request.method == "DELETE" and len(parts) == 2:
            process["running"] = False
            return httpx.Response(200, json={"success": True, "data": {}})
        return httpx.Response(404, json={"code": "NOT_FOUND", "message": runtime_path})

    def _read(self, sandbox: dict[str, Any], request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode() or "{}")
        try:
            target = self._host_path(sandbox, body["path"])
        except PermissionError:
            return httpx.Response(403, json={"code": "FORBIDDEN", "message": body["path"]})
        if not target.is_file():
            return httpx.Response(404, json={"code": "NOT_FOUND"})
        content = target.read_text(encoding="utf-8")
        return httpx.Response(200, json={"success": True, "data": {"content": content, "encoding": "utf8"}})

    def _write(self, sandbox: dict[str, Any], request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode() or "{}")
        try:
            target = self._host_path(sandbox, body["path"])
        except PermissionError:
            return httpx.Response(403, json={"code": "FORBIDDEN", "message": body["path"]})
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(body.get("content") or "", encoding="utf-8")
        return httpx.Response(200, json={"success": True, "data": {}})

    def _info(self, path: Path) -> dict[str, Any]:
        st = path.lstat()
        now = datetime.now(UTC).isoformat().replace("+00:00", "Z")
        return {
            "name": path.name,
            "path": "/" + str(path).split("/home/", 1)[-1] if "/home/" in str(path) else path.name,
            "size": st.st_size,
            "isDir": stat.S_ISDIR(st.st_mode),
            "isFile": stat.S_ISREG(st.st_mode),
            "isSymlink": stat.S_ISLNK(st.st_mode),
            "permissions": stat.S_IMODE(st.st_mode),
            "owner": "agent",
            "group": "agent",
            "modTime": now,
            "accessTime": now,
        }

    def _list(self, sandbox: dict[str, Any], encoded: str) -> httpx.Response:
        try:
            target = self._host_path(sandbox, encoded)
        except PermissionError:
            return httpx.Response(403, json={"code": "FORBIDDEN", "message": encoded})
        if not target.is_dir():
            return httpx.Response(404, json={"code": "NOT_FOUND"})
        entries = [self._info(child) for child in sorted(target.iterdir())]
        return httpx.Response(200, json={"success": True, "data": {"entries": entries}})

    def _stat(self, sandbox: dict[str, Any], encoded: str) -> httpx.Response:
        try:
            target = self._host_path(sandbox, encoded)
        except PermissionError:
            return httpx.Response(403, json={"code": "FORBIDDEN", "message": encoded})
        if not target.exists():
            return httpx.Response(404, json={"code": "NOT_FOUND"})
        return httpx.Response(200, json={"success": True, "data": self._info(target)})

    def _mkdir(self, sandbox: dict[str, Any], encoded: str) -> httpx.Response:
        try:
            target = self._host_path(sandbox, encoded)
        except PermissionError:
            return httpx.Response(403, json={"code": "FORBIDDEN", "message": encoded})
        target.mkdir(parents=True, exist_ok=True)
        return httpx.Response(200, json={"success": True, "data": {"created": True}})

    def _download(self, sandbox: dict[str, Any], encoded: str) -> httpx.Response:
        try:
            target = self._host_path(sandbox, encoded)
        except PermissionError:
            return httpx.Response(403, json={"code": "FORBIDDEN", "message": encoded})
        if not target.is_file():
            return httpx.Response(404, json={"code": "NOT_FOUND"})
        return httpx.Response(200, content=target.read_bytes())

    def _upload_start(self, sandbox: dict[str, Any], request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode() or "{}")
        upload_id = uuid.uuid4().hex
        self.uploads[upload_id] = {"sandbox": sandbox, "path": body["path"], "parts": {}, "sha256": body.get("sha256"), "size": body.get("totalBytes")}
        return httpx.Response(200, json={"success": True, "data": {"uploadId": upload_id, "partSize": 1024 * 1024}})

    def _upload_rest(self, sandbox: dict[str, Any], runtime_path: str, request: httpx.Request) -> httpx.Response:
        rest = runtime_path[len("/fs/upload-session/") :]
        upload_id, _, tail = rest.partition("/")
        upload = self.uploads.get(upload_id)
        if upload is None:
            return httpx.Response(404, json={"code": "NOT_FOUND"})
        if request.method == "PUT" and tail.startswith("parts/"):
            index = int(tail.split("/", 1)[1])
            upload["parts"][index] = request.content
            return httpx.Response(200, json={"success": True, "data": {}})
        if request.method == "POST" and tail == "commit":
            payload = b"".join(upload["parts"][i] for i in sorted(upload["parts"]))
            try:
                target = self._host_path(sandbox, upload["path"])
            except PermissionError:
                return httpx.Response(403, json={"code": "FORBIDDEN", "message": upload["path"]})
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(payload)
            digest = hashlib.sha256(payload).hexdigest()
            return httpx.Response(200, json={"success": True, "data": {"path": upload["path"], "size": len(payload), "hash": digest}})
        if request.method == "DELETE":
            self.uploads.pop(upload_id, None)
            return httpx.Response(200, json={"success": True, "data": {}})
        return httpx.Response(404, json={"code": "NOT_FOUND"})


def install_transport(client: Any, api: FakeTangleAPI) -> None:
    """Point a live SDK client at the fake transport."""
    client._http._client.close()
    client._http._client = httpx.Client(
        base_url=client._config.base_url,
        transport=httpx.MockTransport(api.handler),
        headers={"Authorization": f"Bearer {client._config.api_key}"},
    )
