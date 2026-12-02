# strands-kosa8 (TypeScript)

**[kosa8](https://kosa8.com): Zero Trust cybersecurity infrastructure for AI agents.** Every agent sealed in its own microVM. Every action verified and recorded.

Run a [Strands Agents](https://strandsagents.com) TypeScript agent's shell commands and file edits in a [kosa8 Cloud](https://kosa8.com) microVM sandbox instead of on your machine.

`Kosa8Sandbox` implements the Strands [`Sandbox`](https://strandsagents.com/docs/user-guide/sdk/sandbox/custom-sandbox/) interface (it extends `PosixShellSandbox`). Pass it to `new Agent({ sandbox })` and the agent's `sandbox_shell` and `sandbox_file_editor` tools run inside a sealed kosa8 sandbox. It is tested against `@strands-agents/sdk` 1.27 and uses [`@kosa8/sdk`](https://www.npmjs.com/package/@kosa8/sdk).

## Install

```bash
npm install strands-kosa8 @strands-agents/sdk
```

## Configuration

Set `KOSA8_API_KEY` to a kosa8 Cloud API key. Create one at [app.kosa8.com](https://app.kosa8.com), or run `kosa8 login` (the key it saves is used when `KOSA8_API_KEY` is unset).

```bash
export KOSA8_API_KEY=k8c_live_...
```

kosa8 has a free Starter plan, no card needed. Plans are at [kosa8.com/pricing](https://kosa8.com/pricing/).

## Quick start

```ts
import { Agent } from '@strands-agents/sdk'
import { Kosa8Sandbox } from 'strands-kosa8'

await using sandbox = new Kosa8Sandbox({ ttlS: 3600 }) // deleted when the block ends
const agent = new Agent({ sandbox })
await agent.invoke('Write fizzbuzz.py in /workspace, run it with python3 and show the output')
```

Without `await using`, call `await sandbox.close()` in a `finally`. The sandbox is created on first use and lives until `close()`, so files and installed packages last between commands. Each command runs in a fresh shell: variables and `cd` do not carry over.

Direct use:

```ts
const sandbox = new Kosa8Sandbox({ ttlS: 600 })
try {
  const result = await sandbox.execute('python3 -c "print(2+2)"')
  console.log(result.exitCode, result.stdout) // 0 4
  await sandbox.writeText('/workspace/notes.txt', 'hello\n')
  console.log(await sandbox.readText('/workspace/notes.txt'))
  console.log((await sandbox.listFiles('/workspace')).map((f) => f.name))
} finally {
  await sandbox.close()
}
```

## Options

| Option | Default | |
|---|---|---|
| `sandboxId` | none | attach to an existing kosa8 sandbox instead of creating one |
| `apiKey` | `KOSA8_API_KEY` | kosa8 Cloud API key |
| `baseUrl` | `https://api.kosa8.com` | API address (or `KOSA8_CLOUD_URL`) |
| `cloud` | none | a `Kosa8Cloud` client, or options to build one |
| `template` | `python` | kosa8 template: Python 3.12 and a POSIX shell. `node`, `base` and others from `cloud.templates()` |
| `image` | none | OCI image instead of a template |
| `size` | template size | vCPU x GiB: `2x4`, `4x8`, `8x16` or `16x32` |
| `region` | chosen by kosa8 | `us-ash1`, `eu-hel1`, `us` or `eu` |
| `ttlS` | none | lifetime: kosa8 deletes the sandbox this many seconds after it starts, even if `close()` never runs. Recommended |
| `sleepAfterS` | account setting | idle seconds before the sandbox sleeps; the next command wakes it |
| `persistent` | account setting | run every command in one long-lived container |
| `env` | none | environment for every command (per-call `env` wins) |
| `internet` | on | `false` turns off the open internet |
| `egressAllow`, `egressPresets` | none | hosts and named host sets the sandbox may reach |
| `secrets` | none | names of org secrets the sandbox holds |
| `labels`, `name` | none | stored on the sandbox |
| `workingDir` | `/workspace` | where commands start; relative paths resolve against it |
| `onClose` | `delete` (`keep` when attached) | what `close()` does: `delete`, `sleep` or `keep` |
| `runDir` | `/tmp/.strands-kosa8` | where the command wrapper keeps its run files |

## How the interface maps to kosa8

| Strands `Sandbox` method | kosa8 Cloud |
|---|---|
| `executeStreaming` | a buffered exec that starts a small `sh` wrapper, then waits for it; output comes back byte-exact when the command ends |
| `executeCodeStreaming` | inherited from `PosixShellSandbox` (code piped to the interpreter over `executeStreaming`) |
| `readFile`, `writeFile`, `removeFile`, `listFiles` | the kosa8 files API (the streamed endpoint for files over 8 MiB) |
| `getTools` | `sandbox_shell` and `sandbox_file_editor`, bound to this sandbox |

`timeout` is enforced inside the sandbox (the command's process group is killed, `SandboxTimeoutError`); an aborted `signal` kills it too (`SandboxAbortError`). Missing paths raise `SandboxPathNotFoundError`, directories where a file is expected raise `SandboxIsADirectoryError`.

## Tests

```bash
npm test                                # unit tests, against a mocked kosa8 API
KOSA8_API_KEY=... npm run test:live     # live tier, on kosa8 Cloud
```

## License

MIT. See [LICENSE](LICENSE).
