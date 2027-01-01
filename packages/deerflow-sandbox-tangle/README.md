# Tangle sandbox provider for DeerFlow

This package runs each DeerFlow sandbox on [Tangle](https://tangle.tools).
DeerFlow's repository asks new third-party sandbox providers to ship as
independent packages and to load through `sandbox.use: "pkg.mod:Class"`.
This package follows that rule. It is not added under `deerflow/community/`.

The adapter implements DeerFlow's `Sandbox` and `SandboxProvider` contracts
and calls the published Python SDK `tangle-sandbox`. It uses these documented
operations only:

- `POST /v1/sandboxes` through `Sandbox.create`, with `agent=False`
- `SandboxInstance.exec`, which runs `bash` through `POST /v1/sandboxes/{id}/runtime/process/spawn`
- `read` / `write` for UTF-8 text
- `box.fs.stat`, `mkdir`, `upload_data`, and `download` for bytes
- `DELETE /v1/sandboxes/{id}` through `SandboxInstance.delete`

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
are stored under `{home_dir}/skills`. Bootstrap tries to symlink
`/mnt/user-data` and `/mnt/skills` so shell commands can use those paths.
The file APIs remap both prefixes even when the symlink cannot be created.

A new sandbox restores the thread's Gateway files and uploads the skill
projection. Release copies `/mnt/user-data/outputs` back to thread storage
and parks the sandbox in a process-local warm pool.

## Gaps

- `TODO`: Python SDK `fs.download` returns the whole file and has no
  `max_bytes` argument. The provider checks `fs.stat` first and checks the
  returned length again. A file that grows between those checks can still be
  read in full.
- `TODO`: command cancellation is not wired. The Python `exec` API waits for
  the command and does not document a cancel call on that helper.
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
