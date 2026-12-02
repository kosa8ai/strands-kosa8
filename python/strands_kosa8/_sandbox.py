"""`Kosa8Sandbox`: a Strands Agents sandbox backed by a kosa8 Cloud microVM.

Strands' :class:`~strands.sandbox.Sandbox` interface has six abstract operations. This module maps
them onto kosa8 Cloud:

- ``execute_streaming``: a buffered kosa8 exec that starts a small ``sh`` wrapper and waits for it
  (see ``_exec.py``), so a command may outlive one 90 s request, ``timeout`` is enforced inside the
  sandbox and ``cancel_signal`` kills the command's process group.
- ``execute_code_streaming``: inherited from :class:`~strands.sandbox.PosixShellSandbox` (the code is
  base64 encoded and piped to the interpreter over ``execute_streaming``).
- ``read_file``, ``write_file``, ``remove_file``, ``list_files``: the kosa8 files API, no shell.

The sandbox is created on first use and deleted by :meth:`Kosa8Sandbox.close`. Every call goes
through a thread-backed HTTP transport, so one ``Kosa8Sandbox`` works from any event loop, including
the fresh loop Strands opens for each synchronous ``agent(...)`` call.
"""

from __future__ import annotations

import asyncio
import errno
import logging
import posixpath
import threading
import warnings
import weakref
from collections.abc import AsyncGenerator, Awaitable, Mapping, Sequence
from types import TracebackType
from typing import Any, Literal, TypeVar

from kosa8 import AsyncCloud, AsyncCloudSandbox, CloudSandbox
from kosa8.errors import Kosa8ApiError, Kosa8NotFoundError
from strands.sandbox import PosixShellSandbox
from strands.sandbox.errors import SandboxAbortError, SandboxPathNotFoundError, SandboxTimeoutError
from strands.sandbox.types import ExecutionResult, FileInfo, StreamChunk
from strands.types.tools import AgentTool

from ._exec import CommandRunner, RunError, RunTimeout, check_env

logger = logging.getLogger(__name__)

T = TypeVar("T")

OnClose = Literal["delete", "sleep", "keep"]

#: Files at or under this size go through the plain files endpoint; larger ones use the streamed one.
PLAIN_FILE_LIMIT = 8 * 1024 * 1024
#: How often a running command checks ``cancel_signal``, in seconds.
CANCEL_POLL_S = 0.2

_SANDBOX_SHELL_DESCRIPTION = (
    "Executes shell commands and returns output (stdout), error (stderr), and exit_code (non-zero means the "
    "command failed). Each call runs in a fresh shell; "
    "state such as variables and the working directory does not persist across calls."
)


def _threaded_opener() -> Any:
    """The kosa8 SDK's standard-library transport, run in a thread per request.

    Unlike the pooled httpx transport it is not tied to one event loop, which matters because
    Strands runs each synchronous ``agent(...)`` call on a loop of its own.
    """
    from kosa8 import cloud as _cloud_module

    return getattr(_cloud_module, "_urllib_open", None)


def _egress_body(internet: bool | None, allow: Sequence[str] | None, presets: Sequence[str] | None) -> dict[str, Any] | None:
    body: dict[str, Any] = {}
    if internet is not None:
        body["internet"] = internet
    if allow is not None:
        body["allow"] = list(allow)
    if presets is not None:
        body["presets"] = list(presets)
    return body or None


class Kosa8Sandbox(PosixShellSandbox):
    """Run a Strands agent's commands and file operations in a kosa8 Cloud microVM sandbox.

    Example::

        from strands import Agent
        from strands_kosa8 import Kosa8Sandbox

        with Kosa8Sandbox(ttl_s=3600) as sandbox:
            agent = Agent(sandbox=sandbox)
            agent("Write fizzbuzz.py in /workspace, run it and show the output")

    The sandbox is created on the first operation (or by :meth:`start`) and lives until
    :meth:`close`, so files and installed packages last between commands. Each command still runs in
    a fresh shell: variables and ``cd`` do not carry over, as with the built-in sandboxes.

    Args:
        sandbox_id: Attach to an existing kosa8 sandbox instead of creating one.
        api_key: kosa8 Cloud API key. Defaults to ``KOSA8_API_KEY``, then the key ``kosa8 login`` saved.
        base_url: API address. Defaults to ``KOSA8_CLOUD_URL``, then ``https://api.kosa8.com``.
        cloud: A ready ``kosa8.AsyncCloud`` to use instead (you close it).
        template: kosa8 template for a new sandbox (default ``"python"``: Python 3.12 and a POSIX shell).
        image: OCI image for a new sandbox, instead of a template.
        size: vCPU x GiB for a new sandbox, such as ``"2x4"``.
        region: ``"us-ash1"``, ``"eu-hel1"``, ``"us"`` or ``"eu"``. Chosen by kosa8 when unset.
        ttl_s: Lifetime in seconds: kosa8 deletes the sandbox this long after it starts, even if
            :meth:`close` never runs. Recommended.
        sleep_after_s: Idle seconds before the sandbox sleeps; the next command wakes it.
        persistent: Run every command in one long-lived container.
        env: Environment for every command (per-call ``env`` wins). Sent with each command, never
            stored on the sandbox.
        internet: ``False`` turns off the open internet for a new sandbox.
        egress_allow: Hosts a new sandbox may reach.
        egress_presets: Named host sets a new sandbox may reach, such as ``"pypi"``.
        secrets: Names of org secrets a new sandbox holds (set in the kosa8 dashboard or CLI).
        labels: Labels stored on a new sandbox.
        name: Name stored on a new sandbox.
        working_dir: Directory commands start in, created when the sandbox starts. Relative file paths
            resolve against it. Default ``/workspace``.
        on_close: What :meth:`close` does with the sandbox: ``"delete"``, ``"sleep"`` or ``"keep"``.
            Defaults to ``"delete"`` for a sandbox this object created and ``"keep"`` for one it attached to.
        run_dir: Where the command wrapper keeps its run files inside the sandbox.
    """

    def __init__(
        self,
        sandbox_id: str | None = None,
        *,
        api_key: str | None = None,
        base_url: str | None = None,
        cloud: AsyncCloud | None = None,
        template: str | None = "python",
        image: str | None = None,
        size: str | None = None,
        region: str | None = None,
        ttl_s: int | None = None,
        sleep_after_s: int | None = None,
        persistent: bool | None = None,
        env: Mapping[str, str] | None = None,
        internet: bool | None = None,
        egress_allow: Sequence[str] | None = None,
        egress_presets: Sequence[str] | None = None,
        secrets: Sequence[str] | None = None,
        labels: Mapping[str, str] | None = None,
        name: str | None = None,
        working_dir: str = "/workspace",
        on_close: OnClose | None = None,
        run_dir: str = "/tmp/.strands-kosa8",
    ) -> None:
        if not working_dir.startswith("/"):
            raise ValueError(f"working_dir must be an absolute path, got {working_dir!r}")
        if on_close not in (None, "delete", "sleep", "keep"):
            raise ValueError(f"on_close must be 'delete', 'sleep' or 'keep', got {on_close!r}")
        self.working_dir = posixpath.normpath(working_dir)
        self._env = check_env(env)
        self._sandbox_id = sandbox_id
        self._attached = sandbox_id is not None
        self.on_close: OnClose = on_close or ("keep" if self._attached else "delete")
        create: dict[str, Any] = {
            "template": None if image else template,
            "image": image,
            "size": size,
            "region": region,
            "ttl_s": ttl_s,
            "sleep_after_s": sleep_after_s,
            "persistent": persistent,
            "egress": _egress_body(internet, egress_allow, egress_presets),
            "secrets": list(secrets) if secrets is not None else None,
            "labels": dict(labels) if labels else None,
            "name": name,
        }
        self._create_kwargs = {k: v for k, v in create.items() if v is not None}
        self._own_cloud = cloud is None
        if cloud is None:
            opener = _threaded_opener()
            cloud = AsyncCloud(api_key, base_url=base_url, opener=opener) if opener else AsyncCloud(api_key, base_url=base_url)
        self._cloud = cloud
        self._box: AsyncCloudSandbox | None = AsyncCloudSandbox(cloud, {"id": sandbox_id, "state": "running"}) if sandbox_id else None
        self._ready = False
        self._closed = False
        self._locks: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Lock] = weakref.WeakKeyDictionary()
        self._runner = CommandRunner(self._exec_request, run_root=run_dir)

    def __repr__(self) -> str:
        return f"Kosa8Sandbox(sandbox_id={self._sandbox_id!r}, working_dir={self.working_dir!r})"

    # ---- kosa8 specifics ----

    @property
    def cloud(self) -> AsyncCloud:
        """The ``kosa8.AsyncCloud`` client this sandbox uses."""
        return self._cloud

    @property
    def sandbox_id(self) -> str | None:
        """The kosa8 sandbox id (``sbx_...``), or ``None`` before the sandbox is created."""
        return self._sandbox_id

    @property
    def sandbox(self) -> AsyncCloudSandbox | None:
        """The ``kosa8.AsyncCloudSandbox`` behind this sandbox, for kosa8 features Strands has no call for."""
        return self._box

    async def start(self) -> Kosa8Sandbox:
        """Create the kosa8 sandbox (or check the attached one) and its working directory. Idempotent."""
        await self._ensure()
        return self

    async def close(self) -> None:
        """Apply ``on_close`` to the sandbox (delete it by default) and close the HTTP client if this object opened it.

        A sandbox that is already gone counts as deleted. Safe to call more than once.
        """
        if self._closed:
            return
        self._closed = True
        box, self._box = self._box, None
        self._ready = False
        try:
            if box is not None:
                if self.on_close == "delete":
                    try:
                        await box.delete()
                    except Kosa8NotFoundError:
                        pass
                elif self.on_close == "sleep":
                    await box.sleep()
        finally:
            if self._own_cloud:
                await self._cloud.aclose()

    def close_sync(self) -> None:
        """:meth:`close` for code with no event loop running, such as after a synchronous ``agent(...)`` call."""
        if self._closed:
            return
        self._closed = True
        box_id = self._box.id if self._box is not None else None
        self._box = None
        self._ready = False
        if box_id is None:
            return
        handle = CloudSandbox(self._cloud.sync(), {"id": box_id, "state": "running"})
        if self.on_close == "delete":
            try:
                handle.delete()
            except Kosa8NotFoundError:
                pass
        elif self.on_close == "sleep":
            handle.sleep()

    async def __aenter__(self) -> Kosa8Sandbox:
        return await self.start()

    async def __aexit__(self, exc_type: type[BaseException] | None, exc: BaseException | None, tb: TracebackType | None) -> None:
        await self.close()

    def __enter__(self) -> Kosa8Sandbox:
        """Synchronous context manager: the sandbox is created on first use and closed on the way out."""
        return self

    def __exit__(self, exc_type: type[BaseException] | None, exc: BaseException | None, tb: TracebackType | None) -> None:
        self.close_sync()

    def _lock(self) -> asyncio.Lock:
        loop = asyncio.get_running_loop()
        lock = self._locks.get(loop)
        if lock is None:
            lock = self._locks[loop] = asyncio.Lock()
        return lock

    async def _ensure(self) -> AsyncCloudSandbox:
        if self._closed:
            raise RuntimeError("this Kosa8Sandbox is closed")
        if self._ready and self._box is not None:
            return self._box
        async with self._lock():
            if self._ready and self._box is not None:
                return self._box
            if self._box is None:
                self._box = await self._cloud.sandboxes.create(**self._create_kwargs)
                self._sandbox_id = self._box.id
                logger.debug("sandbox_id=<%s> | created kosa8 sandbox", self._box.id)
            else:
                # Checks the attached sandbox exists; a sleeping one wakes on the exec below.
                await self._box.refresh()
            out = await self._box.exec(["mkdir", "-p", "--", self.working_dir])
            if out.exit_code != 0:
                raise OSError(f"could not create {self.working_dir} in kosa8 sandbox {self._box.id}: {out.stderr.strip()}")
            self._ready = True
            return self._box

    async def _exec_request(self, argv: list[str], env: Mapping[str, str]) -> Any:
        box = await self._ensure()
        return await box.exec(argv, env=dict(env) if env else None)

    def _abs(self, path: str) -> str:
        if not path:
            raise ValueError("a path is required")
        return posixpath.normpath(path if path.startswith("/") else posixpath.join(self.working_dir, path))

    # ---- Sandbox interface: execution ----

    async def execute_streaming(
        self,
        command: str,
        *,
        timeout: float | None = None,
        cwd: str | None = None,
        env: dict[str, str] | None = None,
        cancel_signal: threading.Event | None = None,
        **kwargs: Any,
    ) -> AsyncGenerator[StreamChunk | ExecutionResult, None]:
        """Run a shell command in the kosa8 sandbox.

        The command runs under ``sh -c`` in ``cwd`` (default ``working_dir``) with stdin at EOF. Output
        is collected in the sandbox and yielded when the command ends: a stdout chunk, a stderr chunk
        (each only when not empty), then the :class:`ExecutionResult`.

        Raises:
            ValueError: If an environment variable name is invalid.
            SandboxTimeoutError: If the command outlives ``timeout`` (it is killed in the sandbox).
            SandboxAbortError: If ``cancel_signal`` is set before the command ends (it is killed).
            OSError: If kosa8 could not start the command or returned an answer this package does not understand.
            kosa8.errors.Kosa8Error: If the kosa8 API refused the request.
        """
        merged = {**self._env, **check_env(env)}
        run_cwd = self._abs(cwd) if cwd else self.working_dir
        try:
            out = await self._cancellable(self._runner.run(command, cwd=run_cwd, env=merged, timeout=timeout), cancel_signal)
        except RunTimeout as e:
            raise SandboxTimeoutError(timeout) from e
        except RunError as e:
            raise OSError(str(e)) from e
        stdout = out.stdout.decode("utf-8", errors="replace")
        stderr = out.stderr.decode("utf-8", errors="replace")
        if out.timed_out:
            raise SandboxTimeoutError(timeout, stdout, stderr)
        if stdout:
            yield StreamChunk(data=stdout, stream_type="stdout")
        if stderr:
            yield StreamChunk(data=stderr, stream_type="stderr")
        yield ExecutionResult(exit_code=out.exit_code, stdout=stdout, stderr=stderr)

    @staticmethod
    async def _cancellable(work: Awaitable[T], cancel_signal: threading.Event | None) -> T:
        if cancel_signal is None:
            return await work
        if cancel_signal.is_set():
            if asyncio.iscoroutine(work):
                work.close()
            raise SandboxAbortError()
        task = asyncio.ensure_future(work)
        try:
            while True:
                done, _ = await asyncio.wait({task}, timeout=CANCEL_POLL_S)
                if done:
                    return task.result()
                if cancel_signal.is_set():
                    break
        except BaseException:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            raise
        # Cancelling the task makes the runner kill the command's process group in the sandbox.
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        raise SandboxAbortError()

    # ---- Sandbox interface: files (kosa8 files API) ----

    async def read_file(self, path: str, **kwargs: Any) -> bytes:
        """Read a file through the kosa8 files API.

        Raises:
            SandboxPathNotFoundError: If the file does not exist.
            IsADirectoryError: If ``path`` is a directory.
            PermissionError: If kosa8 refuses access to the path.
            OSError: For other kosa8 errors.
        """
        full = self._abs(path)
        box = await self._ensure()
        try:
            try:
                return await box.files.read(full)
            except Kosa8ApiError as e:
                if e.status != 413 and "too large" not in str(e).lower():
                    raise
                return await box.files.read_raw(full)
        except Kosa8ApiError as e:
            raise self._file_error(e, path) from e

    async def write_file(self, path: str, content: bytes, **kwargs: Any) -> None:
        """Create or replace a file through the kosa8 files API. Parent directories are created.

        Raises:
            IsADirectoryError: If ``path`` is a directory.
            PermissionError: If kosa8 refuses access to the path.
            OSError: For other kosa8 errors.
        """
        full = self._abs(path)
        box = await self._ensure()
        data = bytes(content)
        try:
            if len(data) <= PLAIN_FILE_LIMIT:
                await box.files.write(full, data)
            else:
                parent = posixpath.dirname(full)
                if parent and parent != "/":
                    await box.files.mkdir(parent)
                await box.files.write_raw(full, data)
        except Kosa8ApiError as e:
            raise self._file_error(e, path) from e

    async def remove_file(self, path: str, **kwargs: Any) -> None:
        """Remove a file through the kosa8 files API.

        Raises:
            SandboxPathNotFoundError: If the file does not exist (a :class:`FileNotFoundError`).
            IsADirectoryError: If ``path`` is a directory with files in it.
            OSError: For other kosa8 errors.
        """
        full = self._abs(path)
        box = await self._ensure()
        try:
            await box.files.delete(full)
        except Kosa8ApiError as e:
            raise self._file_error(e, path) from e

    async def list_files(self, path: str, **kwargs: Any) -> list[FileInfo]:
        """List a directory through the kosa8 files API, hidden entries included.

        Raises:
            SandboxPathNotFoundError: If the directory does not exist, or ``path`` is not a directory.
            OSError: For other kosa8 errors.
        """
        full = self._abs(path)
        box = await self._ensure()
        try:
            entries = await box.files.list(full)
        except Kosa8ApiError as e:
            raise self._file_error(e, path) from e
        # Listing a file returns the file itself; the interface treats a non-directory as not found.
        if len(entries) == 1 and posixpath.normpath(str(entries[0].get("path", ""))) == full and entries[0].get("type") != "dir":
            raise SandboxPathNotFoundError(path)
        out: list[FileInfo] = []
        for entry in entries:
            name = entry.get("name")
            if not name or name in (".", ".."):
                continue
            kind = entry.get("type")
            is_dir = kind == "dir" if kind else None
            size = entry.get("size")
            out.append(FileInfo(name=str(name), is_dir=is_dir, size=size if isinstance(size, int) and not is_dir else None))
        return out

    @staticmethod
    def _file_error(e: Kosa8ApiError, path: str) -> OSError:
        message = str(e)
        lowered = message.lower()
        if isinstance(e, Kosa8NotFoundError) or e.status == 404:
            return SandboxPathNotFoundError(path)
        if "is a folder" in lowered or "is a directory" in lowered:
            return IsADirectoryError(errno.EISDIR, "Is a directory", path)
        if e.status == 403 and "permission" in lowered:
            return PermissionError(errno.EACCES, "Permission denied", path)
        return OSError(message)

    # ---- Tool vending ----

    def get_tools(self) -> list[AgentTool]:
        """The ``sandbox_shell`` and ``sandbox_file_editor`` tools, bound to this sandbox."""
        from strands.vended_tools.file_editor import make_file_editor
        from strands.vended_tools.shell import make_shell

        try:
            from strands.vended_tools.file_editor.file_editor import DEFAULT_FILE_EDITOR_DESCRIPTION
        except ImportError:  # pragma: no cover - older or newer layouts
            DEFAULT_FILE_EDITOR_DESCRIPTION = "View, create and edit files."
        try:
            from strands.vended_tools.shell.types import SANDBOX_SHELL_DESCRIPTION
        except ImportError:  # pragma: no cover
            SANDBOX_SHELL_DESCRIPTION = _SANDBOX_SHELL_DESCRIPTION

        where = f"in a kosa8 Cloud microVM sandbox. Working directory: {self.working_dir}."
        # make_file_editor is deprecated for direct use; the built-in sandboxes still vend it this way.
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)
            file_editor_tool = make_file_editor(
                sandbox=self,
                name="sandbox_file_editor",
                description=f"{DEFAULT_FILE_EDITOR_DESCRIPTION} Files are {where}",
            )
        return [
            file_editor_tool,
            make_shell(sandbox=self, name="sandbox_shell", description=f"{SANDBOX_SHELL_DESCRIPTION} Runs {where}"),
        ]
