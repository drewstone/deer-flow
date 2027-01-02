"""``TangleSandboxProvider`` — DeerFlow provider backed by Tangle sandboxes.

Each ``(user_id, thread_id)`` scope gets one Tangle sandbox created with
``agent=False``, so DeerFlow's own tools run the commands. Released sandboxes
stay in a process-local warm pool until ``idle_timeout``.

Provider-specific settings live under ``sandbox.options``. The Tangle SDK is
imported when the provider builds its client, so importing this module does
not require a live API key.
"""

from __future__ import annotations

import logging
import os
import shlex
import threading
import time
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from functools import partial
from pathlib import Path
from typing import Any

from deerflow.config import get_app_config
from deerflow.sandbox.acquire_serialization import AcquireSerializer
from deerflow.sandbox.identity import derive_sandbox_scope_token
from deerflow.sandbox.sandbox import Sandbox, _validate_extra_env
from deerflow.sandbox.sandbox_provider import SandboxProvider
from deerflow.sandbox.warm_pool import WarmPoolLifecycleMixin

from .sandbox import DEFAULT_COMMAND_TIMEOUT, DEFAULT_TANGLE_HOME_DIR, TangleSandbox

logger = logging.getLogger(__name__)

_SANDBOX_NAME_PREFIX = "deerflow-tangle-"
DEFAULT_MAX_LIFETIME_SECONDS = 4 * 60 * 60
_BOOTSTRAP_TIMEOUT = 30.0
_MAX_UPLOAD_FILES = 2000
_MAX_UPLOAD_BYTES = 128 * 1024 * 1024
_SKILL_CATEGORIES = ("public", "custom", "legacy", "integrations")


def _bootstrap_script(home_dir: str, skills_path: str) -> str:
    home = shlex.quote(home_dir)
    skills = shlex.quote(skills_path)
    return (
        f"mkdir -p {home}/workspace {home}/uploads {home}/outputs {skills}; "
        f"if [ ! -e /mnt/user-data ] || [ -L /mnt/user-data ]; then "
        f"  mkdir -p /mnt 2>/dev/null && ln -sfn {home} /mnt/user-data 2>/dev/null || true; "
        f"fi; "
        f"if [ ! -e /mnt/skills ] || [ -L /mnt/skills ]; then "
        f"  mkdir -p /mnt 2>/dev/null && ln -sfn {skills} /mnt/skills 2>/dev/null || true; "
        f"fi; "
        f"echo BOOTSTRAP_OK"
    )


def _import_sandbox_client() -> Any:
    try:
        from tangle_sandbox import Sandbox
    except ImportError as exc:  # pragma: no cover - depends on the package extra
        raise ImportError("TangleSandboxProvider requires tangle-sandbox. Install it with: pip install deerflow-sandbox-tangle") from exc
    return Sandbox


class TangleSandboxProvider(WarmPoolLifecycleMixin[TangleSandbox], SandboxProvider):
    """Run each DeerFlow sandbox as a Tangle cloud sandbox."""

    uses_thread_data_mounts = False
    needs_upload_permission_adjustment = True
    supports_isolated_bash = True
    supports_agent_skill_isolation = True
    _idle_checker_thread_name = "tangle-idle-reaper"

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._sandboxes: dict[str, TangleSandbox] = {}
        self._thread_sandboxes: dict[tuple[str, str], str] = {}
        self._warm_pool: dict[str, tuple[TangleSandbox, float]] = {}
        self._acquire_serializer: AcquireSerializer[str] = AcquireSerializer(thread_name_prefix="tangle-acquire-wait")
        self._idle_checker_stop = threading.Event()
        self._idle_checker_thread: threading.Thread | None = None
        self._shutdown_called = False
        self._accepting = True
        self._client: Any | None = None
        self._config = self._load_config()
        self._start_idle_checker()

    @staticmethod
    def _sandbox_id(thread_id: str, user_id: str) -> str:
        return derive_sandbox_scope_token(user_id=user_id, thread_id=thread_id)

    @staticmethod
    def _thread_key(thread_id: str, user_id: str | None) -> tuple[str, str]:
        return (user_id or "", thread_id)

    def _load_config(self) -> dict[str, Any]:
        sandbox_config = get_app_config().sandbox
        options = dict(getattr(sandbox_config, "options", None) or {})
        environment = dict(getattr(sandbox_config, "environment", None) or {})
        _validate_extra_env(environment)
        api_key = options.get("api_key") or os.environ.get("TANGLE_API_KEY")
        if isinstance(api_key, str) and api_key.startswith("$"):
            api_key = os.environ.get(api_key[1:], api_key)
        replicas = getattr(sandbox_config, "replicas", None)
        idle_timeout = getattr(sandbox_config, "idle_timeout", None)
        command_timeout = getattr(sandbox_config, "bash_command_timeout", None)
        skills_path = options.get("skills_path")
        if not skills_path:
            skills = getattr(get_app_config(), "skills", None)
            skills_path = getattr(skills, "container_path", None) or "/mnt/skills"
        home_dir = str(options.get("home_dir") or DEFAULT_TANGLE_HOME_DIR)
        # Skills default to /mnt/skills. The file APIs remap /mnt/user-data under
        # home_dir; skills stay at the configured container path when that path
        # is writable, otherwise they live under home_dir/skills.
        if skills_path == "/mnt/skills":
            skills_path = f"{home_dir.rstrip('/')}/skills"
        return {
            "api_key": api_key,
            "base_url": options.get("base_url"),
            "runtime": options.get("runtime"),
            "image": options.get("environment") or options.get("image"),
            "cpu_cores": options.get("cpu_cores"),
            "memory_mb": options.get("memory_mb"),
            "disk_gb": options.get("disk_gb"),
            "max_lifetime_seconds": options.get("max_lifetime_seconds", DEFAULT_MAX_LIFETIME_SECONDS),
            "max_spend_usd": options.get("max_spend_usd"),
            "timeout_ms": int(options.get("timeout_ms") or 30000),
            "home_dir": home_dir,
            "skills_path": str(skills_path),
            "environment": environment,
            "replicas": replicas if replicas is not None else self.DEFAULT_REPLICAS,
            "idle_timeout": idle_timeout if idle_timeout is not None else self.DEFAULT_IDLE_TIMEOUT,
            "command_timeout": float(command_timeout if command_timeout is not None else DEFAULT_COMMAND_TIMEOUT),
        }

    def _get_client(self) -> Any:
        with self._lock:
            if self._client is not None:
                return self._client
        client_cls = _import_sandbox_client()
        kwargs: dict[str, Any] = {"timeout_ms": self._config["timeout_ms"]}
        if self._config["api_key"]:
            kwargs["api_key"] = self._config["api_key"]
        if self._config["base_url"]:
            kwargs["base_url"] = self._config["base_url"]
        client = client_cls(**kwargs)
        with self._lock:
            if self._client is None:
                self._client = client
            return self._client

    def _start_idle_checker(self) -> None:
        if self._config["idle_timeout"] <= 0:
            return
        super()._start_idle_checker()

    def _active_count_locked(self) -> int:
        return len(self._sandboxes)

    def _destroy_warm_entry(self, sandbox_id: str, entry: TangleSandbox, *, reason: str) -> None:
        self._close_quietly(entry, context=f"warm pool, reason={reason}")

    @contextmanager
    def _acquiring(self) -> Iterator[None]:
        with self._lock:
            if not self._accepting:
                raise RuntimeError("Tangle provider is retired or shutting down")
        yield

    def acquire(self, thread_id: str | None = None, *, user_id: str | None = None) -> str:
        with self._acquiring():
            if thread_id is None:
                sandbox_id = uuid.uuid4().hex[:16]
                sandbox = self._create_sandbox(sandbox_id, thread_id=None, user_id=user_id)
                return self._publish_sandbox(sandbox)

            key = self._thread_key(thread_id, user_id)
            sandbox_id = self._sandbox_id(thread_id, user_id or "")
            with self._acquire_serializer.hold(sandbox_id):
                return self._acquire_scope_locked(key, sandbox_id, thread_id=thread_id, user_id=user_id)

    async def acquire_async(self, thread_id: str | None = None, *, user_id: str | None = None) -> str:
        acquire = partial(self.acquire, thread_id, user_id=user_id)
        return await self._acquire_serializer.run_on_executor(acquire)

    def _acquire_scope_locked(self, key: tuple[str, str], sandbox_id: str, *, thread_id: str, user_id: str | None) -> str:
        with self._lock:
            if not self._accepting:
                raise RuntimeError("Tangle provider is retired or shutting down")
            existing = self._thread_sandboxes.get(key)
            if existing is not None and existing in self._sandboxes:
                return existing

        reclaimed = self._reclaim_warm_pool(sandbox_id)
        if reclaimed is not None:
            with self._lock:
                if not self._accepting:
                    raise RuntimeError("Tangle provider retired or shut down during acquire")
                self._thread_sandboxes[key] = reclaimed
            return reclaimed

        sandbox = self._create_sandbox(sandbox_id, thread_id=thread_id, user_id=user_id)
        return self._publish_sandbox(sandbox, key)

    def _publish_sandbox(self, sandbox: TangleSandbox, key: tuple[str, str] | None = None) -> str:
        with self._lock:
            if self._accepting:
                self._sandboxes[sandbox.id] = sandbox
                if key is not None:
                    self._thread_sandboxes[key] = sandbox.id
                return sandbox.id
        self._close_quietly(sandbox, context="acquired after provider retirement")
        raise RuntimeError("Tangle provider retired or shut down during acquire")

    def _create_sandbox(self, sandbox_id: str, *, thread_id: str | None, user_id: str | None) -> TangleSandbox:
        replicas, total = self._replica_count()
        if total >= replicas:
            evicted = self._evict_oldest_warm()
            self._log_replicas_soft_cap(replicas, sandbox_id, evicted)

        create_kwargs: dict[str, Any] = {
            "name": f"{_SANDBOX_NAME_PREFIX}{sandbox_id}",
            "agent": False,
            "metadata": {"deerflow_scope": sandbox_id},
        }
        if self._config["runtime"]:
            create_kwargs["runtime"] = self._config["runtime"]
        if self._config["image"]:
            create_kwargs["environment"] = self._config["image"]
        resources = {}
        if self._config["cpu_cores"] is not None:
            resources["cpu_cores"] = int(self._config["cpu_cores"])
        if self._config["memory_mb"] is not None:
            resources["memory_mb"] = int(self._config["memory_mb"])
        if self._config["disk_gb"] is not None:
            resources["disk_gb"] = int(self._config["disk_gb"])
        if resources:
            from tangle_sandbox import SandboxResources

            create_kwargs["resources"] = SandboxResources(**resources)
        if self._config["environment"]:
            create_kwargs["env"] = self._config["environment"]
        lifetime = self._config["max_lifetime_seconds"]
        if lifetime:
            create_kwargs["max_lifetime_seconds"] = int(lifetime)
        if self._config["max_spend_usd"] is not None:
            create_kwargs["max_spend_usd"] = float(self._config["max_spend_usd"])
        # tangle-sandbox 0.2.1 CreateSandboxOptions has no privilege field.
        # Do not pass options["privilege"]; create() would reject the keyword.

        box = self._get_client().create(**create_kwargs)
        sandbox = TangleSandbox(
            sandbox_id,
            box,
            default_env=self._config["environment"],
            home_dir=self._config["home_dir"],
            skills_path=self._config["skills_path"],
            command_timeout=self._config["command_timeout"],
        )
        try:
            result = sandbox.execute_command(_bootstrap_script(self._config["home_dir"], self._config["skills_path"]), timeout=_BOOTSTRAP_TIMEOUT)
            if "BOOTSTRAP_OK" not in str(result):
                logger.warning("Tangle bootstrap for %s did not report success: %s", sandbox_id, result)
            if thread_id and user_id:
                self._restore_thread_files(sandbox, thread_id=thread_id, user_id=user_id)
                self._upload_shared_skills(sandbox, thread_id=thread_id, user_id=user_id)
        except Exception:
            self._close_quietly(sandbox, context="create setup failure")
            raise
        logger.info("Created Tangle sandbox %s (remote=%s)", sandbox_id, sandbox.remote_id)
        return sandbox

    def _reclaim_warm_pool(self, sandbox_id: str) -> str | None:
        with self._lock:
            if sandbox_id not in self._warm_pool:
                return None
            sandbox, _ = self._warm_pool[sandbox_id]
        if not sandbox.ping():
            with self._lock:
                warm_entry = self._warm_pool.pop(sandbox_id, None)
            if warm_entry is not None:
                self._destroy_warm_entry(sandbox_id, warm_entry[0], reason="health_check_failed")
            return None
        with self._lock:
            warm_entry = self._warm_pool.pop(sandbox_id, None)
            if warm_entry is None:
                return None
            if self._accepting:
                self._sandboxes[sandbox_id] = warm_entry[0]
                logger.info("Reclaimed warm-pool Tangle sandbox %s", sandbox_id)
                return sandbox_id
        self._close_quietly(warm_entry[0], context="reclaimed after provider retirement")
        raise RuntimeError("Tangle provider retired or shut down during acquire")

    def get(self, sandbox_id: str) -> Sandbox | None:
        with self._lock:
            return self._sandboxes.get(sandbox_id)

    def get_scoped(self, sandbox_id: str, *, thread_id: str, user_id: str) -> Sandbox | None:
        expected = self._sandbox_id(thread_id, user_id)
        if sandbox_id != expected:
            return None
        with self._lock:
            if self._thread_sandboxes.get(self._thread_key(thread_id, user_id)) != sandbox_id:
                return None
            return self._sandboxes.get(sandbox_id)

    def release(self, sandbox_id: str) -> None:
        with self._lock:
            sandbox = self._sandboxes.get(sandbox_id)
            scope = next((key for key, value in self._thread_sandboxes.items() if value == sandbox_id), None)
        if sandbox is None:
            return
        if scope is not None and scope[0]:
            try:
                self._sync_outputs_to_host(sandbox, thread_id=scope[1], user_id=scope[0])
            except Exception:
                logger.warning("Failed to synchronize Tangle outputs for %s", sandbox_id, exc_info=True)
        close_sandbox: TangleSandbox | None = None
        with self._lock:
            sandbox = self._sandboxes.pop(sandbox_id, None)
            for key in [k for k, sid in self._thread_sandboxes.items() if sid == sandbox_id]:
                self._thread_sandboxes.pop(key, None)
            if sandbox is None:
                return
            if self._shutdown_called:
                close_sandbox = sandbox
            else:
                self._warm_pool[sandbox_id] = (sandbox, time.monotonic())
        if close_sandbox is not None:
            self._close_quietly(close_sandbox, context="released during shutdown")

    def reset(self) -> None:
        with self._lock:
            self._accepting = False
            now = time.monotonic()
            for sandbox_id, sandbox in self._sandboxes.items():
                self._warm_pool.setdefault(sandbox_id, (sandbox, now))
            self._sandboxes.clear()
            self._thread_sandboxes.clear()
            self._acquire_serializer.close()

    def shutdown(self) -> None:
        with self._lock:
            self._shutdown_called = True
            self._accepting = False
        self._acquire_serializer.close()
        self._stop_idle_checker()
        with self._lock:
            active = list(self._sandboxes.values())
            warm = [sandbox for sandbox, _ in self._warm_pool.values()]
            self._sandboxes.clear()
            self._warm_pool.clear()
            self._thread_sandboxes.clear()
            client = self._client
            self._client = None
        for sandbox in {id(box): box for box in active + warm}.values():
            self._close_quietly(sandbox, context="shutdown")
        if client is not None:
            client.close()

    def delete_thread_storage(self, thread_id: str, *, user_id: str | None) -> None:
        sandbox_id = self._sandbox_id(thread_id, user_id or "")
        with self._lock:
            sandbox = self._sandboxes.pop(sandbox_id, None)
            warm = self._warm_pool.pop(sandbox_id, None)
            for key in [k for k, sid in self._thread_sandboxes.items() if sid == sandbox_id]:
                self._thread_sandboxes.pop(key, None)
        target = sandbox or (warm[0] if warm is not None else None)
        if target is not None:
            target.close()

    def sync_agent_skills(self, sandbox_id: str, *, thread_id: str, user_id: str, projection: Any) -> None:
        with self._acquire_serializer.hold(sandbox_id):
            with self._lock:
                sandbox = self._sandboxes.get(sandbox_id)
                owner_matches = self._thread_sandboxes.get(self._thread_key(thread_id, user_id)) == sandbox_id
            if sandbox is None or not owner_matches:
                raise RuntimeError(f"Tangle sandbox {sandbox_id} is not available for skill synchronization")
            self._upload_skills(sandbox, projection)

    def _upload_shared_skills(self, sandbox: TangleSandbox, *, thread_id: str, user_id: str) -> None:
        from deerflow.config.paths import get_paths
        from deerflow.skills.projection import ensure_skill_projections
        from deerflow.skills.storage import get_or_new_user_skill_storage

        try:
            if get_paths().thread_skills_view_dir(thread_id, user_id=user_id).exists():
                return
            storage = get_or_new_user_skill_storage(user_id, app_config=get_app_config())
            projection = ensure_skill_projections(storage)
            self._upload_skills(sandbox, projection)
        except Exception as exc:
            logger.warning("Could not upload the skills projection for Tangle sandbox %s: %s", sandbox.id, exc)

    def _restore_thread_files(self, sandbox: TangleSandbox, *, thread_id: str, user_id: str) -> None:
        from deerflow.config.paths import get_paths

        paths = get_paths()
        sources = [
            (paths.sandbox_uploads_dir(thread_id, user_id=user_id), "uploads"),
            (paths.sandbox_work_dir(thread_id, user_id=user_id), "workspace"),
            (paths.sandbox_outputs_dir(thread_id, user_id=user_id), "outputs"),
        ]
        self._upload_trees(sandbox, sources, dest_root=self._config["home_dir"])

    def _upload_skills(self, sandbox: TangleSandbox, projection: Any) -> None:
        sources = [(Path(getattr(projection, category)), category) for category in _SKILL_CATEGORIES]
        dest = self._config["skills_path"]
        sandbox.execute_command(f"rm -rf -- {shlex.quote(dest)} && mkdir -p -- {shlex.quote(dest)}", timeout=_BOOTSTRAP_TIMEOUT)
        self._upload_trees(sandbox, sources, dest_root=dest)

    def _upload_trees(self, sandbox: TangleSandbox, sources: list[tuple[Path, str]], *, dest_root: str) -> None:
        files = 0
        total = 0
        box = sandbox._box
        for source, arcname in sources:
            if source.is_symlink() or not source.is_dir():
                continue
            for path in sorted(source.rglob("*")):
                if path.is_symlink() or not path.is_file():
                    continue
                files += 1
                size = path.stat().st_size
                total += size
                if files > _MAX_UPLOAD_FILES or total > _MAX_UPLOAD_BYTES:
                    raise RuntimeError("Tangle upload exceeds the file or byte limit")
                relative = path.relative_to(source).as_posix()
                remote = f"{dest_root.rstrip('/')}/{arcname}/{relative}"
                parent = str(Path(remote).parent).replace("\\", "/")
                box.fs.mkdir(parent, recursive=True)
                box.fs.upload_data(remote, path.read_bytes())

    def _sync_outputs_to_host(self, sandbox: TangleSandbox, *, thread_id: str, user_id: str) -> None:
        from deerflow.config.paths import get_paths

        root = get_paths().sandbox_outputs_dir(thread_id, user_id=user_id)
        root.mkdir(parents=True, exist_ok=True)
        try:
            matches, _truncated = sandbox.glob("/mnt/user-data/outputs", "**/*", include_dirs=False, max_results=2000)
        except Exception:
            logger.warning("Could not list Tangle outputs for %s", sandbox.id, exc_info=True)
            return
        prefix = "/mnt/user-data/outputs/"
        for remote_path in matches:
            if not remote_path.startswith(prefix):
                continue
            relative = remote_path[len(prefix) :]
            if not relative or ".." in Path(relative).parts:
                continue
            target = (root / relative).resolve()
            if root.resolve() not in target.parents and target != root.resolve():
                continue
            target.parent.mkdir(parents=True, exist_ok=True)
            data = sandbox.download_file(remote_path)
            target.write_bytes(data)

    def _close_quietly(self, sandbox: TangleSandbox, *, context: str) -> None:
        try:
            sandbox.close()
        except Exception as exc:
            logger.warning("Error closing Tangle sandbox %s (%s): %s", sandbox.id, context, exc)
