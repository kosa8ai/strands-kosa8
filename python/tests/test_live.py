"""Live tier: real kosa8 Cloud sandboxes. Skipped unless KOSA8_API_KEY is set.

Every sandbox gets a short lifetime (``ttl_s``) and a label, and is deleted when its test ends, so a
crashed run cannot leak one for long.
"""

from __future__ import annotations

import asyncio
import json
import os
import threading
from collections.abc import AsyncIterator
from typing import Any

import pytest
from kosa8 import AsyncCloud
from kosa8.errors import Kosa8NotFoundError
from strands.sandbox import ExecutionResult, StreamChunk
from strands.sandbox.errors import SandboxAbortError, SandboxPathNotFoundError, SandboxTimeoutError

from strands_kosa8 import Kosa8Sandbox

from .conftest import ScriptedModel, result_text, text, tool_call, tool_results

pytestmark = pytest.mark.kosa8_live

TTL_S = 600
LABELS = {"purpose": "strands-kosa8-tests"}
BASE_URL = os.getenv("KOSA8_CLOUD_URL") or None


GONE = ("deleted", "deleting", "stopped", "stopping", "gone")


async def state_of(sandbox_id: str) -> str:
    """The sandbox's state, or "gone" once kosa8 no longer knows it."""
    async with AsyncCloud(base_url=BASE_URL) as cloud:
        try:
            return (await cloud.sandboxes.get(sandbox_id)).state
        except Kosa8NotFoundError:
            return "gone"


def live(**kw: Any) -> Kosa8Sandbox:
    kw.setdefault("ttl_s", TTL_S)
    kw.setdefault("labels", LABELS)
    kw.setdefault("base_url", BASE_URL)
    return Kosa8Sandbox(**kw)


@pytest.fixture
async def sandbox() -> AsyncIterator[Kosa8Sandbox]:
    sb = live()
    try:
        yield sb
    finally:
        await sb.close()


async def test_exec_files_and_delete(sandbox: Kosa8Sandbox) -> None:
    result = await sandbox.execute('python3 -c "print(2+2)"')
    assert (result.exit_code, result.stdout) == (0, "4\n")
    sid = sandbox.sandbox_id
    assert sid and sid.startswith("sbx_")

    chunks = [c async for c in sandbox.execute_streaming("echo out; echo err >&2; exit 2")]
    assert StreamChunk("out\n", "stdout") in chunks and StreamChunk("err\n", "stderr") in chunks
    assert isinstance(chunks[-1], ExecutionResult) and chunks[-1].exit_code == 2

    code = await sandbox.execute_code("import platform; print(platform.python_version()[:2])", "python3")
    assert code.stdout == "3.\n"

    await sandbox.write_text("/workspace/notes/hello.txt", "hello from strands-kosa8\n")
    assert await sandbox.read_text("/workspace/notes/hello.txt") == "hello from strands-kosa8\n"
    assert (await sandbox.execute("cat notes/hello.txt")).stdout == "hello from strands-kosa8\n"
    blob = bytes(range(256)) * 64
    await sandbox.write_file("bin/blob.dat", blob)
    assert await sandbox.read_file("bin/blob.dat") == blob

    names = {e.name: e for e in await sandbox.list_files("/workspace")}
    assert names["notes"].is_dir is True and names["bin"].is_dir is True
    files = {e.name: e for e in await sandbox.list_files("notes")}
    assert files["hello.txt"].is_dir is False and files["hello.txt"].size == 25

    with pytest.raises(SandboxPathNotFoundError):
        await sandbox.read_file("notes/missing.txt")
    with pytest.raises(IsADirectoryError):
        await sandbox.read_file("notes")
    with pytest.raises(SandboxPathNotFoundError):
        await sandbox.list_files("notes/hello.txt")

    await sandbox.remove_file("notes/hello.txt")
    with pytest.raises(FileNotFoundError):
        await sandbox.read_file("notes/hello.txt")
    with pytest.raises(FileNotFoundError):
        await sandbox.remove_file("notes/hello.txt")

    await sandbox.close()
    assert await state_of(sid) in GONE


async def test_env_cwd_timeout_and_cancel(sandbox: Kosa8Sandbox) -> None:
    out = await sandbox.execute('mkdir -p sub && cd sub && pwd && echo "$GREETING"', env={"GREETING": "hi there"})
    assert out.stdout == "/workspace/sub\nhi there\n"
    assert (await sandbox.execute("pwd", cwd="sub")).stdout == "/workspace/sub\n"

    with pytest.raises(SandboxTimeoutError):
        await sandbox.execute("sleep 30; touch late-timeout", timeout=2)

    event = threading.Event()
    asyncio.get_running_loop().call_later(2, event.set)
    with pytest.raises(SandboxAbortError):
        await sandbox.execute("sleep 30; touch late-cancel", cancel_signal=event)

    await asyncio.sleep(3)
    left = (await sandbox.execute("ls late-* 2>/dev/null | wc -l")).stdout.strip()
    assert left == "0"


async def test_large_file_and_long_command(sandbox: Kosa8Sandbox) -> None:
    data = os.urandom(9 * 1024 * 1024)
    await sandbox.write_file("big/deep/data.bin", data)
    assert await sandbox.read_file("big/deep/data.bin") == data
    out = await sandbox.execute("sleep 95; echo survived", timeout=150)
    assert out.stdout == "survived\n"


def test_strands_agent_runs_in_kosa8() -> None:
    """A real Strands Agent loop (scripted model, no LLM) whose tools run in a kosa8 Cloud sandbox."""
    from strands import Agent

    model = ScriptedModel(
        [
            tool_call("sandbox_shell", "t1", command='python3 -c "print(2+2)"'),
            tool_call("sandbox_file_editor", "t2", command="create", path="/workspace/agent.txt", file_text="written by the agent\n"),
            tool_call("sandbox_file_editor", "t3", command="view", path="/workspace/agent.txt"),
            text("done"),
        ]
    )
    with live() as sb:
        agent = Agent(model=model, sandbox=sb, callback_handler=None)
        result = agent("Compute 2+2 in Python, then write and read a file.")
        assert str(result).strip() == "done"
        results = tool_results(agent.messages)
        assert results["t1"]["status"] == "success" and '"output": "4\\n"' in result_text(results["t1"])
        assert results["t2"]["status"] == "success"
        assert "written by the agent" in result_text(results["t3"])
        direct = agent.tool.sandbox_shell(command="cat /workspace/agent.txt")
        assert "written by the agent" in json.dumps(direct)
        sid = sb.sandbox_id
    assert sid is not None

    assert asyncio.run(state_of(sid)) in GONE
