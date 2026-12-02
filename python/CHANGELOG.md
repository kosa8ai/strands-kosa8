# Changelog

## 0.1.0

- First version: `Kosa8Sandbox`, a Strands Agents `Sandbox` (a `PosixShellSandbox`) on kosa8 Cloud microVMs, tested against `strands-agents` 1.68.
- Commands run over kosa8 buffered exec through a small `sh` wrapper, so they can outlive one 90 s request; output is byte-exact; `timeout` and `cancel_signal` kill the command's process group inside the sandbox.
- Files through the kosa8 files API (the streamed endpoint past 8 MiB). Vends `sandbox_shell` and `sandbox_file_editor`.
- The sandbox is created on first use and deleted by `close()` (or `with` / `async with`); attach to an existing one with `Kosa8Sandbox("sbx_...")`.
