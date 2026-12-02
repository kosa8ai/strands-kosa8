# strands-kosa8

**[kosa8](https://kosa8.com): Zero Trust cybersecurity infrastructure for AI agents.** Every agent sealed in its own microVM. Every action verified and recorded.

Run a [Strands Agents](https://strandsagents.com) agent's shell commands and file edits in a [kosa8 Cloud](https://kosa8.com) microVM sandbox instead of on your machine.

`Kosa8Sandbox` implements the Strands [`Sandbox`](https://strandsagents.com/docs/user-guide/sdk/sandbox/custom-sandbox/) interface. Pass it to `Agent(sandbox=...)` and the agent's `sandbox_shell` and `sandbox_file_editor` tools, and your own tools that call `tool_context.agent.sandbox`, run inside a sealed kosa8 sandbox. It is tested against `strands-agents` 1.68.

## Install

```bash
pip install strands-kosa8
```

```bash
uv add strands-kosa8
```

## Configuration

Set `KOSA8_API_KEY` to a kosa8 Cloud API key. Create one at [app.kosa8.com](https://app.kosa8.com), or run `kosa8 login` (the key it saves is used when `KOSA8_API_KEY` is unset).

```bash
export KOSA8_API_KEY=k8c_live_...
```

kosa8 has a free Starter plan, no card needed. Plans are at [kosa8.com/pricing](https://kosa8.com/pricing/).

## Quick start

```python
from strands import Agent
from strands_kosa8 import Kosa8Sandbox

with Kosa8Sandbox(ttl_s=3600) as sandbox:  # deletes the sandbox on the way out
    agent = Agent(sandbox=sandbox)
    agent("Write fizzbuzz.py in /workspace, run it with python3 and show the output")
```

The sandbox is created on first use and lives until `close()` (or the end of the `with` block), so files and installed packages last between commands. As with the built-in sandboxes, each command runs in a fresh shell: variables and `cd` do not carry over.

### From async code

```python
import asyncio

from strands_kosa8 import Kosa8Sandbox


async def main() -> None:
    async with Kosa8Sandbox(ttl_s=600) as sandbox:
        result = await sandbox.execute('python3 -c "print(2+2)"')
        print(result.exit_code, result.stdout)  # 0 4

        await sandbox.write_text("/workspace/notes.txt", "hello\n")
        print(await sandbox.read_text("/workspace/notes.txt"))
        print([f.name for f in await sandbox.list_files("/workspace")])

        async for chunk in sandbox.execute_streaming("ls -la"):
            print(chunk)


asyncio.run(main())
```

### Your own tools

```python
from strands import Agent, tool
from strands.types.tools import ToolContext


@tool(context="tool_context")
async def run_tests(tool_context: ToolContext) -> str:
    """Run the test suite in the sandbox."""
    result = await tool_context.agent.sandbox.execute("python3 -m pytest -q", timeout=600)
    return result.stdout + result.stderr


agent = Agent(sandbox=Kosa8Sandbox(ttl_s=3600), tools=[run_tests])
```

### An existing sandbox

```python
sandbox = Kosa8Sandbox("sbx_...")  # attach; close() keeps it unless on_close="delete"
```

## Options

| Option | Default | |
|---|---|---|
| `sandbox_id` | none | attach to an existing kosa8 sandbox instead of creating one |
| `api_key` | `KOSA8_API_KEY` | kosa8 Cloud API key |
| `base_url` | `https://api.kosa8.com` | API address (or `KOSA8_CLOUD_URL`) |
| `cloud` | none | a ready `kosa8.AsyncCloud` to use (you close it) |
| `template` | `"python"` | kosa8 template: Python 3.12 and a POSIX shell. `"node"`, `"base"`, `"universal-2x4"` and others: see `kosa8.AsyncCloud().templates()` |
| `image` | none | OCI image instead of a template |
| `size` | template size | vCPU x GiB: `2x4`, `4x8`, `8x16` or `16x32` |
| `region` | chosen by kosa8 | `us-ash1`, `eu-hel1`, `us` or `eu` |
| `ttl_s` | none | lifetime: kosa8 deletes the sandbox this many seconds after it starts, even if `close()` never runs. Recommended |
| `sleep_after_s` | account setting | idle seconds before the sandbox sleeps; the next command wakes it |
| `persistent` | account setting | run every command in one long-lived container |
| `env` | none | environment for every command (per-call `env` wins); sent with each command, never stored on the sandbox |
| `internet` | on | `False` turns off the open internet |
| `egress_allow` | none | hosts the sandbox may reach |
| `egress_presets` | none | named host sets, such as `pypi` or `npm` |
| `secrets` | none | names of org secrets the sandbox holds (set in the kosa8 dashboard or CLI) |
| `labels`, `name` | none | stored on the sandbox |
| `working_dir` | `/workspace` | where commands start; created when the sandbox starts; relative file paths resolve against it |
| `on_close` | `"delete"` (`"keep"` when attached) | what `close()` does: `"delete"`, `"sleep"` or `"keep"` |
| `run_dir` | `/tmp/.strands-kosa8` | where the command wrapper keeps its run files |

`sandbox.sandbox_id` is the kosa8 id, and `sandbox.sandbox` is the `kosa8.AsyncCloudSandbox` for kosa8 features Strands has no call for (snapshots, previews, forks, checkpoints).

## How the interface maps to kosa8

| Strands `Sandbox` method | kosa8 Cloud |
|---|---|
| `execute_streaming` | a buffered exec that starts a small `sh` wrapper, then waits for it; output comes back byte-exact when the command ends, as one stdout chunk, one stderr chunk and the `ExecutionResult` |
| `execute_code_streaming` | inherited from `PosixShellSandbox`: the code is base64 encoded and piped to the interpreter (`python3`, `node`, ...) over `execute_streaming` |
| `read_file` | files API (`GET .../files`; the streamed endpoint for files over 8 MiB) |
| `write_file` | files API (`PUT .../files`, parent folders created; the streamed endpoint over 8 MiB) |
| `remove_file` | files API (`DELETE .../files`) |
| `list_files` | files API (`GET .../files/list`), hidden entries included |
| `get_tools` | `sandbox_shell` and `sandbox_file_editor`, bound to this sandbox |

Execution options:

- `timeout` is enforced inside the sandbox by a watchdog that kills the command's process group; the call raises `SandboxTimeoutError` with the output so far. A command may run longer than one 90 s request.
- `cancel_signal` (set by `agent.cancel()`) kills the command's process group and raises `SandboxAbortError`. A signal that is already set aborts before anything runs.
- `cwd` defaults to `working_dir`; a relative `cwd` resolves against it.
- `env` names are checked (POSIX names; `K8_` is reserved), and values are passed as environment variables, never pasted into the command.

Errors: a missing path raises `SandboxPathNotFoundError` (a `FileNotFoundError`), a directory where a file is expected raises `IsADirectoryError`, and other kosa8 refusals raise `OSError`, or the `kosa8.errors` exception (with `status`, `code` and, for a payment refusal, `upgrade_url`) from execution and sandbox creation.

## Limits

- Output is returned when the command ends, not streamed while it runs. Each output stream keeps its first 16 MiB.
- Each synchronous `agent(...)` call runs on a new event loop, so `Kosa8Sandbox` uses the kosa8 SDK's standard-library transport in a thread per request rather than a pooled connection.
- The sandbox image needs a POSIX `sh`, `base64`, `dd` and the usual coreutils, which kosa8's templates include.

## Tests

```bash
uv run --group test pytest tests/test_sandbox.py               # unit tests, against a mocked kosa8 API
KOSA8_API_KEY=... uv run --group test pytest tests/test_live.py  # live tier, on kosa8 Cloud
```

The unit tests run every method against a mocked kosa8 API that executes the wrapper scripts locally, plus a real Strands `Agent` loop driven by a scripted model. The live tier (skipped without `KOSA8_API_KEY`) creates real sandboxes with a 10 minute `ttl_s`, runs `python3 -c "print(2+2)"`, files (including a 9 MiB file), env, cwd, a timeout, a cancellation, a command longer than one 90 s request and a Strands `Agent` run, and deletes every sandbox it creates.

## License

MIT. See [LICENSE](LICENSE).
