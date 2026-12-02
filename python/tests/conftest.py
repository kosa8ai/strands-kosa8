"""Shared fixtures: the mocked kosa8 API, a sandbox on it, a scripted model, and the gate for the live tier."""

from __future__ import annotations

import json
import os
import shutil
import sys
from collections.abc import AsyncGenerator, AsyncIterator, Sequence
from pathlib import Path
from typing import Any

import pytest
from strands.models import Model

from strands_kosa8 import Kosa8Sandbox

from .fake_kosa8 import FakeKosa8


def pytest_runtest_setup(item: pytest.Item) -> None:
    """Run the live tier only with a non-empty ``KOSA8_API_KEY``."""
    if item.get_closest_marker("kosa8_live") is None:
        return
    if os.getenv("KOSA8_API_KEY"):  # pragma: no cover - live job
        return
    pytest.skip("requires a non-empty KOSA8_API_KEY")


# util-linux `setsid`, for hosts without one (macOS): a new session, forking first if already a group leader.
_SETSID = """#!{python}
import os, sys
try:
    os.setsid()
except OSError:
    if os.fork():
        os._exit(0)
    os.setsid()
os.execvp(sys.argv[1], sys.argv[1:])
"""


@pytest.fixture(scope="session")
def setsid_dir(tmp_path_factory: pytest.TempPathFactory) -> str | None:
    if shutil.which("setsid"):
        return None
    bin_dir = tmp_path_factory.mktemp("bin")
    shim = bin_dir / "setsid"
    shim.write_text(_SETSID.format(python=sys.executable))
    shim.chmod(0o755)
    return str(bin_dir)


@pytest.fixture
async def fake(setsid_dir: str | None) -> AsyncIterator[FakeKosa8]:
    fake = FakeKosa8(path_prefix=setsid_dir)
    yield fake
    await fake.reap()


@pytest.fixture
def workspace(tmp_path: Path) -> Path:
    return (tmp_path / "workspace").resolve()


@pytest.fixture
def run_dir(tmp_path: Path) -> str:
    return str((tmp_path / "run").resolve())


@pytest.fixture
def make_sandbox(fake: FakeKosa8, workspace: Path, run_dir: str) -> Any:
    def make(**kw: Any) -> Kosa8Sandbox:
        kw.setdefault("cloud", fake.cloud())
        kw.setdefault("working_dir", str(workspace))
        kw.setdefault("run_dir", run_dir)
        return Kosa8Sandbox(**kw)

    return make


@pytest.fixture
async def sandbox(make_sandbox: Any) -> AsyncIterator[Kosa8Sandbox]:
    sb = make_sandbox()
    yield sb
    await sb.close()


class ScriptedModel(Model):
    """A Strands model that answers with prepared assistant messages, one per model call."""

    def __init__(self, responses: Sequence[dict[str, Any]]) -> None:
        self.responses = list(responses)
        self.calls = 0

    def update_config(self, **model_config: Any) -> None:
        pass

    def get_config(self) -> Any:
        return {}

    async def structured_output(self, output_model: Any, prompt: Any, system_prompt: str | None = None, **kwargs: Any) -> Any:
        raise NotImplementedError
        yield  # pragma: no cover

    async def stream(
        self, messages: Any, tool_specs: Any = None, system_prompt: str | None = None, **kwargs: Any
    ) -> AsyncGenerator[Any, None]:
        message = self.responses[self.calls]
        self.calls += 1
        stop = "end_turn"
        yield {"messageStart": {"role": "assistant"}}
        for block in message["content"]:
            if "text" in block:
                yield {"contentBlockStart": {"start": {}}}
                yield {"contentBlockDelta": {"delta": {"text": block["text"]}}}
                yield {"contentBlockStop": {}}
            if "toolUse" in block:
                stop = "tool_use"
                use = block["toolUse"]
                yield {"contentBlockStart": {"start": {"toolUse": {"name": use["name"], "toolUseId": use["toolUseId"]}}}}
                yield {"contentBlockDelta": {"delta": {"toolUse": {"input": json.dumps(use["input"])}}}}
                yield {"contentBlockStop": {}}
        yield {"messageStop": {"stopReason": stop}}


def tool_call(name: str, tool_use_id: str, **inputs: Any) -> dict[str, Any]:
    return {"role": "assistant", "content": [{"toolUse": {"name": name, "toolUseId": tool_use_id, "input": inputs}}]}


def text(value: str) -> dict[str, Any]:
    return {"role": "assistant", "content": [{"text": value}]}


def tool_results(messages: Any) -> dict[str, Any]:
    """toolUseId -> the toolResult block the agent recorded."""
    out: dict[str, Any] = {}
    for message in messages:
        for block in message.get("content", []):
            if "toolResult" in block:
                out[block["toolResult"]["toolUseId"]] = block["toolResult"]
    return out


def result_text(result: dict[str, Any]) -> str:
    parts = []
    for block in result.get("content", []):
        if "text" in block:
            parts.append(block["text"])
        elif "json" in block:
            parts.append(json.dumps(block["json"]))
    return "\n".join(parts)
