"""Unit tests for Kosa8Sandbox against the mocked kosa8 API (tests/fake_kosa8.py)."""

from __future__ import annotations

import asyncio
import json
import threading
import time
from pathlib import Path
from typing import Any

import pytest
from kosa8.errors import Kosa8ApiError
from strands.sandbox import ExecutionResult, PosixShellSandbox, Sandbox, StreamChunk
from strands.sandbox.errors import SandboxAbortError, SandboxPathNotFoundError, SandboxTimeoutError

from strands_kosa8 import Kosa8Sandbox

from .fake_kosa8 import FakeKosa8

# ---- construction and lifecycle ----


def test_is_a_strands_sandbox() -> None:
    assert issubclass(Kosa8Sandbox, PosixShellSandbox)
    assert issubclass(Kosa8Sandbox, Sandbox)
    assert not Kosa8Sandbox.__abstractmethods__


def test_rejects_bad_options() -> None:
    with pytest.raises(ValueError, match="absolute"):
        Kosa8Sandbox(working_dir="workspace", api_key="k8c_live_x")
    with pytest.raises(ValueError, match="on_close"):
        Kosa8Sandbox(on_close="explode", api_key="k8c_live_x")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="environment variable"):
        Kosa8Sandbox(env={"BAD KEY": "1"}, api_key="k8c_live_x")


async def test_creates_lazily_with_options_and_deletes_on_close(fake: FakeKosa8, make_sandbox: Any, workspace: Path) -> None:
    sb = make_sandbox(
        ttl_s=600,
        size="2x4",
        region="us-ash1",
        internet=False,
        egress_allow=["pypi.org"],
        egress_presets=["pypi"],
        secrets=["GH"],
        labels={"purpose": "test"},
        name="strands",
        persistent=True,
        sleep_after_s=120,
    )
    assert sb.sandbox_id is None and fake.count("POST", "/v1/sandboxes") == 0
    result = await sb.execute("echo hi")
    assert result.stdout == "hi\n"
    assert fake.count("POST", "/v1/sandboxes") == 1
    box = fake.sandboxes[sb.sandbox_id]
    assert box.create_body["template"] == "python"
    assert box.create_body["ttl_s"] == 600
    assert box.create_body["egress"] == {"internet": False, "allow": ["pypi.org"], "presets": ["pypi"]}
    assert box.create_body["labels"] == {"purpose": "test"}
    assert workspace.is_dir()  # the working directory is created when the sandbox starts
    await sb.execute("true")
    assert fake.count("POST", "/v1/sandboxes") == 1  # one sandbox for the object's life
    await sb.close()
    assert box.state == "deleted"
    await sb.close()  # idempotent
    with pytest.raises(RuntimeError, match="closed"):
        await sb.execute("true")


async def test_image_replaces_template(fake: FakeKosa8, make_sandbox: Any) -> None:
    async with make_sandbox(image="python:3.12") as sb:
        assert "template" not in fake.sandboxes[sb.sandbox_id].create_body
        assert fake.sandboxes[sb.sandbox_id].create_body["image"] == "python:3.12"


async def test_concurrent_first_use_creates_one_sandbox(fake: FakeKosa8, sandbox: Kosa8Sandbox) -> None:
    results = await asyncio.gather(*(sandbox.execute(f"echo {i}") for i in range(4)))
    assert [r.stdout for r in results] == [f"{i}\n" for i in range(4)]
    assert fake.count("POST", "/v1/sandboxes") == 1


async def test_attach_to_existing_sandbox_keeps_it(fake: FakeKosa8, make_sandbox: Any) -> None:
    async with make_sandbox() as owner:
        owner.on_close = "keep"
        sid = owner.sandbox_id
    async with make_sandbox(sandbox_id=sid) as attached:
        assert (await attached.execute("echo ok")).stdout == "ok\n"
    assert fake.count("POST", "/v1/sandboxes") == 1
    assert fake.sandboxes[sid].state == "running"
    async with make_sandbox(sandbox_id=sid, on_close="sleep"):
        pass
    assert fake.sandboxes[sid].state == "sleeping"


async def test_attach_to_missing_sandbox_fails(make_sandbox: Any) -> None:
    sb = make_sandbox(sandbox_id="sbx_gone")
    with pytest.raises(Kosa8ApiError):
        await sb.execute("true")
    await sb.close()


async def test_create_refusal_propagates(fake: FakeKosa8, make_sandbox: Any) -> None:
    fake.fail("POST", "/v1/sandboxes", 402, "payment_required")
    sb = make_sandbox()
    with pytest.raises(Kosa8ApiError) as info:
        await sb.execute("true")
    assert info.value.status == 402
    await sb.close()


def test_close_sync(setsid_dir: str | None, tmp_path: Path) -> None:
    fake = FakeKosa8(path_prefix=setsid_dir)
    with Kosa8Sandbox(cloud=fake.cloud(), working_dir=str(tmp_path / "ws"), run_dir=str(tmp_path / "run")) as sb:
        out = asyncio.run(sb.execute("echo sync"))
        assert out.stdout == "sync\n"
        sid = sb.sandbox_id
    assert fake.sandboxes[sid].state == "deleted"


# ---- execute / execute_streaming ----


async def test_execute_reports_exit_code_and_both_streams(sandbox: Kosa8Sandbox) -> None:
    result = await sandbox.execute("echo out; echo err >&2; exit 3")
    assert (result.exit_code, result.stdout, result.stderr) == (3, "out\n", "err\n")


async def test_execute_streaming_yields_chunks_then_result(sandbox: Kosa8Sandbox) -> None:
    chunks = [c async for c in sandbox.execute_streaming("printf a; printf b >&2")]
    assert chunks[0] == StreamChunk(data="a", stream_type="stdout")
    assert chunks[1] == StreamChunk(data="b", stream_type="stderr")
    assert isinstance(chunks[-1], ExecutionResult) and chunks[-1].exit_code == 0
    quiet = [c async for c in sandbox.execute_streaming("true")]
    assert len(quiet) == 1 and isinstance(quiet[0], ExecutionResult)


async def test_cwd_defaults_to_working_dir_and_can_be_overridden(sandbox: Kosa8Sandbox, workspace: Path) -> None:
    assert (await sandbox.execute("pwd -P")).stdout.strip() == str(workspace)
    (workspace / "sub").mkdir()
    assert (await sandbox.execute("pwd -P", cwd="sub")).stdout.strip() == str(workspace / "sub")
    assert (await sandbox.execute("pwd -P", cwd=str(workspace / "sub"))).stdout.strip() == str(workspace / "sub")


async def test_env_from_constructor_and_call(make_sandbox: Any) -> None:
    async with make_sandbox(env={"A": "from-init", "B": "init"}) as sb:
        out = await sb.execute('echo "$A $B $C"', env={"B": "call", "C": 'it\'s "quoted" $HOME'})
        assert out.stdout == 'from-init call it\'s "quoted" $HOME\n'
        with pytest.raises(ValueError, match="environment variable"):
            await sb.execute("true", env={"1BAD": "x"})


async def test_output_is_byte_exact_and_large(sandbox: Kosa8Sandbox) -> None:
    out = await sandbox.execute("printf 'line1\\nline2\\n\\0tail'")
    assert out.stdout == "line1\nline2\n\x00tail"
    big = await sandbox.execute("head -c 700000 /dev/zero | tr '\\0' x")
    assert len(big.stdout) == 700000


async def test_large_command_is_staged(fake: FakeKosa8, sandbox: Kosa8Sandbox) -> None:
    payload = "y" * 80_000
    out = await sandbox.execute(f"printf %s '{payload}' | wc -c")
    assert out.stdout.strip() == "80000"


async def test_timeout_raises_and_kills(sandbox: Kosa8Sandbox, workspace: Path) -> None:
    start = time.monotonic()
    with pytest.raises(SandboxTimeoutError):
        await sandbox.execute("echo started; sleep 30; echo never > late.txt", timeout=1)
    assert time.monotonic() - start < 15
    await asyncio.sleep(0.5)
    assert not (workspace / "late.txt").exists()


async def test_cancel_signal_already_set_aborts_before_start(fake: FakeKosa8, sandbox: Kosa8Sandbox) -> None:
    await sandbox.start()
    before = len(fake.exec_bodies)
    event = threading.Event()
    event.set()
    with pytest.raises(SandboxAbortError):
        await sandbox.execute("echo never", cancel_signal=event)
    assert len(fake.exec_bodies) == before


async def test_cancel_signal_kills_running_command(sandbox: Kosa8Sandbox, workspace: Path) -> None:
    await sandbox.start()
    event = threading.Event()
    asyncio.get_running_loop().call_later(0.8, event.set)
    start = time.monotonic()
    with pytest.raises(SandboxAbortError):
        await sandbox.execute("sleep 20; echo late > late.txt", cancel_signal=event)
    assert time.monotonic() - start < 10
    await asyncio.sleep(0.5)
    assert not (workspace / "late.txt").exists()


async def test_execute_code_runs_python(sandbox: Kosa8Sandbox) -> None:
    out = await sandbox.execute_code("import sys\nprint(2 + 2)\nprint('quote \\' \"', file=sys.stderr)", "python3")
    assert (out.exit_code, out.stdout, out.stderr) == (0, "4\n", "quote ' \"\n")
    with pytest.raises(ValueError):
        await sandbox.execute_code("print(1)", "python3; rm -rf /")


# ---- files ----


async def test_write_read_text_and_binary(sandbox: Kosa8Sandbox, workspace: Path) -> None:
    await sandbox.write_text(str(workspace / "a" / "b" / "hello.txt"), "héllo\n")
    assert (workspace / "a" / "b" / "hello.txt").read_text() == "héllo\n"
    assert await sandbox.read_text(str(workspace / "a" / "b" / "hello.txt")) == "héllo\n"
    blob = bytes(range(256)) * 10
    await sandbox.write_file("bin/blob.dat", blob)  # relative to working_dir
    assert (workspace / "bin" / "blob.dat").read_bytes() == blob
    assert await sandbox.read_file("bin/blob.dat") == blob
    # Files and commands see the same filesystem.
    assert (await sandbox.execute("cat a/b/hello.txt")).stdout == "héllo\n"


async def test_large_files_use_the_streamed_endpoint(fake: FakeKosa8, sandbox: Kosa8Sandbox, workspace: Path) -> None:
    fake.max_file_bytes = 1024
    import strands_kosa8._sandbox as mod

    old = mod.PLAIN_FILE_LIMIT
    mod.PLAIN_FILE_LIMIT = 1024
    try:
        data = b"z" * 5000
        await sandbox.write_file("deep/dir/big.bin", data)
        assert fake.count("PUT", "/files/raw") == 1
        assert await sandbox.read_file("deep/dir/big.bin") == data
        assert fake.count("GET", "/files/raw") == 1
    finally:
        mod.PLAIN_FILE_LIMIT = old


async def test_read_errors(sandbox: Kosa8Sandbox, workspace: Path) -> None:
    with pytest.raises(SandboxPathNotFoundError):
        await sandbox.read_file("missing.txt")
    with pytest.raises(FileNotFoundError):
        await sandbox.read_text("missing.txt")
    (workspace / "adir").mkdir(parents=True)
    with pytest.raises(IsADirectoryError):
        await sandbox.read_file("adir")


async def test_list_files(sandbox: Kosa8Sandbox, workspace: Path) -> None:
    await sandbox.write_text("proj/main.py", "print(1)\n")
    await sandbox.write_text("proj/.hidden", "x")
    await sandbox.execute("mkdir -p proj/pkg")
    entries = {e.name: e for e in await sandbox.list_files("proj")}
    assert set(entries) == {"main.py", ".hidden", "pkg"}
    assert entries["main.py"].is_dir is False and entries["main.py"].size == 9
    assert entries["pkg"].is_dir is True and entries["pkg"].size is None
    with pytest.raises(SandboxPathNotFoundError):
        await sandbox.list_files("nope")
    with pytest.raises(SandboxPathNotFoundError):
        await sandbox.list_files("proj/main.py")  # a file is not a directory


async def test_remove_file(sandbox: Kosa8Sandbox, workspace: Path) -> None:
    await sandbox.write_text("gone.txt", "bye")
    await sandbox.remove_file("gone.txt")
    assert not (workspace / "gone.txt").exists()
    with pytest.raises(FileNotFoundError):
        await sandbox.remove_file("gone.txt")
    await sandbox.write_text("full/f.txt", "x")
    with pytest.raises(IsADirectoryError):
        await sandbox.remove_file("full")


async def test_file_api_errors_become_oserror(fake: FakeKosa8, sandbox: Kosa8Sandbox) -> None:
    await sandbox.start()
    fake.fail("GET", "/files", 503, "host_failed", times=5)
    with pytest.raises(OSError):
        await sandbox.read_file("x.txt")


# ---- Strands integration ----


def test_get_tools_vends_shell_and_file_editor() -> None:
    sb = Kosa8Sandbox(api_key="k8c_live_fakefakefakefakefake")
    names = [t.tool_name for t in sb.get_tools()]
    assert names == ["sandbox_file_editor", "sandbox_shell"]
    assert "kosa8" in sb.get_tools()[1].tool_spec["description"]


def test_agent_runs_tools_in_the_sandbox(setsid_dir: str | None, tmp_path: Path) -> None:
    """A real Strands Agent loop (with a scripted model) drives the vended tools through Kosa8Sandbox."""
    from strands import Agent

    from .conftest import ScriptedModel, result_text, text, tool_call, tool_results

    fake = FakeKosa8(path_prefix=setsid_dir)
    ws = (tmp_path / "ws").resolve()
    model = ScriptedModel(
        [
            tool_call("sandbox_shell", "t1", command='python3 -c "print(2+2)"'),
            tool_call("sandbox_file_editor", "t2", command="create", path=str(ws / "note.txt"), file_text="from the agent\n"),
            tool_call("sandbox_shell", "t3", command="cat note.txt"),
            text("done"),
        ]
    )
    with Kosa8Sandbox(cloud=fake.cloud(), working_dir=str(ws), run_dir=str(tmp_path / "run")) as sb:
        agent = Agent(model=model, sandbox=sb, callback_handler=None)
        assert {"sandbox_shell", "sandbox_file_editor"} <= set(agent.tool_names)
        result = agent("go")
        assert str(result).strip() == "done"
        results = tool_results(agent.messages)
        assert results["t1"]["status"] == "success" and "4" in result_text(results["t1"])
        assert results["t2"]["status"] == "success"
        assert "from the agent" in result_text(results["t3"])
        # Direct tool call through the agent's registry.
        direct = agent.tool.sandbox_shell(command="echo direct")
        assert "direct" in json.dumps(direct)
        sid = sb.sandbox_id
    assert (ws / "note.txt").read_text() == "from the agent\n"
    assert fake.sandboxes[sid].state == "deleted"
    assert len(fake.sandboxes) == 1
