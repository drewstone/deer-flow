"""Provider tests that drive the real tangle-sandbox client through a fake HTTP API."""

from __future__ import annotations

import errno
from pathlib import Path
from types import SimpleNamespace

import pytest
from deerflow.sandbox.identity import derive_sandbox_scope_token
from deerflow.sandbox.read_failure import ReadFailureText
from fake_tangle import FakeTangleAPI, install_transport

from deerflow_sandbox_tangle.provider import TangleSandboxProvider
from deerflow_sandbox_tangle.sandbox import TangleSandbox


@pytest.fixture
def app_config(monkeypatch: pytest.MonkeyPatch) -> SimpleNamespace:
    config = SimpleNamespace(
        sandbox=SimpleNamespace(
            options={"api_key": "sk-tan-test", "base_url": "https://sandbox.tangle.tools", "home_dir": "/home/agent"},
            environment={"PYTHONUNBUFFERED": "1"},
            replicas=3,
            idle_timeout=0,
            bash_command_timeout=30,
        ),
        skills=SimpleNamespace(container_path="/mnt/skills"),
    )
    monkeypatch.setattr("deerflow_sandbox_tangle.provider.get_app_config", lambda: config)
    monkeypatch.setattr("deerflow.config.get_app_config", lambda: config)
    return config


@pytest.fixture
def provider(app_config: SimpleNamespace, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> TangleSandboxProvider:
    monkeypatch.setenv("DEER_FLOW_HOME", str(tmp_path / "deer-flow-home"))
    api = FakeTangleAPI(tmp_path / "remote")
    created = TangleSandboxProvider()

    original = created._get_client

    def wrapped() -> object:
        client = original()
        if not getattr(client, "_fake_installed", False):
            install_transport(client, api)
            client._fake_installed = True
        return client

    monkeypatch.setattr(created, "_get_client", wrapped)
    created._fake_api = api  # type: ignore[attr-defined]
    yield created
    created.shutdown()


def test_provider_declares_isolated_bash() -> None:
    assert TangleSandboxProvider.supports_isolated_bash is True
    assert TangleSandbox.persistent_shell_sessions is False
    assert TangleSandbox.marks_read_failures is True


def test_acquire_runs_command_and_file_round_trip(provider: TangleSandboxProvider) -> None:
    sandbox_id = provider.acquire("thread-1", user_id="user-1")
    assert sandbox_id == derive_sandbox_scope_token(user_id="user-1", thread_id="thread-1")
    sandbox = provider.get(sandbox_id)
    assert sandbox is not None
    assert provider.get_scoped(sandbox_id, thread_id="thread-1", user_id="user-1") is sandbox
    assert provider.get_scoped(sandbox_id, thread_id="thread-1", user_id="other") is None

    written = sandbox.execute_command("printf 'hello\\n'")
    assert "hello" in str(written)
    assert written.exit_code == 0

    sandbox.write_file("/mnt/user-data/workspace/notes.txt", "alpha\nbeta\n")
    assert sandbox.read_file("/mnt/user-data/workspace/notes.txt") == "alpha\nbeta\n"
    assert sandbox.read_file("/mnt/user-data/workspace/notes.txt", start_line=2, end_line=2) == "beta"
    sandbox.write_file("/mnt/user-data/workspace/notes.txt", "gamma\n", append=True)
    assert sandbox.read_file("/mnt/user-data/workspace/notes.txt").endswith("gamma\n")

    sandbox.update_file("/mnt/user-data/outputs/blob.bin", b"\x00\x01\x02")
    assert sandbox.download_file("/mnt/user-data/outputs/blob.bin") == b"\x00\x01\x02"

    listing = sandbox.list_dir("/mnt/user-data/workspace")
    assert any(item.endswith("notes.txt") for item in listing)

    matches, truncated = sandbox.glob("/mnt/user-data/workspace", "*.txt")
    assert truncated is False
    assert any(item.endswith("notes.txt") for item in matches)

    hits, grep_truncated = sandbox.grep("/mnt/user-data/workspace", "beta", literal=True)
    assert grep_truncated is False
    assert hits and hits[0].line_number == 2

    missing = sandbox.read_file("/mnt/user-data/workspace/missing.txt")
    assert isinstance(missing, ReadFailureText)

    with pytest.raises(PermissionError):
        sandbox.download_file("/etc/passwd")
    with pytest.raises(PermissionError):
        sandbox.read_file("/mnt/user-data/../etc/passwd")


def test_download_limit_is_enforced(provider: TangleSandboxProvider) -> None:
    sandbox_id = provider.acquire("thread-2", user_id="user-1")
    sandbox = provider.get(sandbox_id)
    assert sandbox is not None
    sandbox.update_file("/mnt/user-data/outputs/big.bin", b"abcdef")
    with pytest.raises(OSError) as caught:
        sandbox.download_file("/mnt/user-data/outputs/big.bin", max_bytes=3)
    assert caught.value.errno == errno.EFBIG


def test_release_reuses_warm_sandbox(provider: TangleSandboxProvider) -> None:
    first = provider.acquire("thread-3", user_id="user-1")
    sandbox = provider.get(first)
    assert sandbox is not None
    sandbox.write_file("/mnt/user-data/workspace/keep.txt", "still here\n")
    provider.release(first)
    assert provider.get(first) is None
    second = provider.acquire("thread-3", user_id="user-1")
    assert second == first
    reused = provider.get(second)
    assert reused is not None
    assert reused.read_file("/mnt/user-data/workspace/keep.txt") == "still here\n"


def test_create_sends_agent_false(provider: TangleSandboxProvider) -> None:
    provider.acquire("thread-4", user_id="user-1")
    bodies = [sandbox["body"] for sandbox in provider._fake_api.sandboxes.values()]  # type: ignore[attr-defined]
    assert bodies
    assert bodies[0]["agent"] is False
    assert "privilege" not in bodies[0]
    assert bodies[0]["name"].startswith("deerflow-tangle-")
    assert ("POST", "/v1/sandboxes") in provider._fake_api.requests  # type: ignore[attr-defined]


def test_untimed_and_long_commands_use_process_spawn(provider: TangleSandboxProvider) -> None:
    sandbox_id = provider.acquire("thread-6", user_id="user-1")
    sandbox = provider.get(sandbox_id)
    assert sandbox is not None
    api = provider._fake_api  # type: ignore[attr-defined]
    api.spawn_bodies.clear()

    untimed = sandbox.execute_command("printf 'untimed\\n'")
    assert untimed.exit_code == 0
    assert "untimed" in str(untimed)
    assert api.spawn_bodies[-1]["blocking"] is False

    api.spawn_bodies.clear()
    long_command = sandbox.execute_command("printf 'long\\n'", timeout=601)
    assert long_command.exit_code == 0
    assert "long" in str(long_command)
    assert api.spawn_bodies[-1]["blocking"] is False
    assert api.spawn_bodies[-1]["timeoutMs"] == 601_000

    api.spawn_bodies.clear()
    short = sandbox.execute_command("printf 'short\\n'", timeout=30)
    assert short.exit_code == 0
    assert api.spawn_bodies[-1].get("blocking", True) is True
    assert api.spawn_bodies[-1]["timeoutMs"] == 30_000


def test_user_data_paths_are_remapped_before_fs_calls(provider: TangleSandboxProvider) -> None:
    sandbox_id = provider.acquire("thread-7", user_id="user-1")
    sandbox = provider.get(sandbox_id)
    assert sandbox is not None
    sandbox.write_file("/mnt/user-data/workspace/mapped.txt", "under home\n")
    assert sandbox.read_file("/mnt/user-data/workspace/mapped.txt") == "under home\n"
    remote = sandbox._box  # type: ignore[attr-defined]
    with pytest.raises(Exception):
        remote.fs.stat("/mnt/user-data/workspace/mapped.txt")
    info = remote.fs.stat("/home/agent/workspace/mapped.txt")
    assert info.is_file


def test_shutdown_deletes_remote_sandbox(provider: TangleSandboxProvider) -> None:
    sandbox_id = provider.acquire("thread-5", user_id="user-1")
    remote_id = provider.get(sandbox_id).remote_id  # type: ignore[union-attr]
    provider.shutdown()
    assert provider._fake_api.sandboxes[remote_id]["status"] == "deleted"  # type: ignore[attr-defined]
