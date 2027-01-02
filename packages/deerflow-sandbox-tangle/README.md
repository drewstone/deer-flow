# Tangle sandbox provider for DeerFlow

This package runs each DeerFlow sandbox on [Tangle](https://tangle.tools).
DeerFlow's repository asks new third-party sandbox providers to ship as
independent packages and to load through `sandbox.use: "pkg.mod:Class"`.
This package follows that rule. It is not added under `deerflow/community/`.

The adapter implements DeerFlow's `Sandbox` and `SandboxProvider` contracts
and calls the published Python SDK `tangle-sandbox` 0.2.1. It uses these
documented operations only:

- `POST /v1/sandboxes` through `Sandbox.create`, with `agent=False`
- `SandboxInstance.exec` for commands whose wait is at most 600 seconds
- `box.process.spawn`, `logs`, and `wait` for untimed commands and for waits longer than 600 seconds
- `box.fs.stat`, `mkdir`, `upload_data`, and `download` for bytes, on paths under `/home/agent`
- `DELETE /v1/sandboxes/{id}` through `SandboxInstance.delete`

`CreateSandboxOptions` in 0.2.1 has no `privilege` field, so the provider does
not send one.

Directory listing, `glob`, and `grep` run DeerFlow's shared remote `find` and
`grep` scripts through `exec`.

## Install

```bash
pip install deerflow-sandbox-tangle
```

Create an API key at <https://id.tangle.tools/app/keys> and set `TANGLE_API_KEY`.

## Configure

```yaml
sandbox:
  use: deerflow_sandbox_tangle:TangleSandboxProvider
  replicas: 3
  idle_timeout: 600
  bash_command_timeout: 600
  environment:
    PYTHONUNBUFFERED: "1"
  options:
    api_key: $TANGLE_API_KEY
    base_url: https://sandbox.tangle.tools
    runtime: firecracker
    cpu_cores: 2
    memory_mb: 4096
    disk_gb: 20
    max_lifetime_seconds: 14400
    home_dir: /home/agent
```

`agent=False` starts a machine for commands and files, with no Tangle coding
agent. DeerFlow keeps its own agent loop.

`/mnt/user-data` is stored under `home_dir` (default `/home/agent`). Skills
are stored under `{home_dir}/skills`. `tangle-sandbox` 0.2.1 file calls accept
paths under `/home/agent` only, so the provider remaps `/mnt/user-data` and
`/mnt/skills` before every `fs` call. Bootstrap also tries to symlink those
prefixes so shell commands can use them.

A new sandbox restores the thread's Gateway files and uploads the skill
projection. Release copies `/mnt/user-data/outputs` back to thread storage
and parks the sandbox in a process-local warm pool.

## Gaps

- `TODO`: Python SDK `fs.download` returns the whole file and has no
  `max_bytes` argument. The provider checks `fs.stat` first and checks the
  returned length again. A file that grows between those checks can still be
  read in full.
- `TODO`: command cancellation is not wired for `box.exec`. A command sent
  through `box.process.spawn` can be killed if the wait fails, and DeerFlow
  still has no cancel hook on `execute_command`.
- Python `box.exec` waits at most 600 seconds. Untimed commands and waits
  longer than 600 seconds use `box.process.spawn`.
- `CreateSandboxOptions` in `tangle-sandbox` 0.2.1 has no `privilege` field.
- `TODO`: cross-process orphan recovery is not implemented. A Gateway restart
  does not reattach sandboxes left by the previous process.
- `TODO`: Tangle snapshots, fleets, stop/resume, and egress policy are
  documented, and this provider does not use them.
- Live sandbox behavior, including whether `/mnt` is writable for the default
  image, was not verified here. No `TANGLE_API_KEY` was available.

## Tests

```bash
cd packages/deerflow-sandbox-tangle
PYTHONPATH=../../backend/packages/harness:. python -m pytest tests -q
```

The tests install an `httpx` mock transport under the real `tangle-sandbox`
client. They do not call the live API.
