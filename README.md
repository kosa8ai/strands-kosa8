# strands-kosa8

**[kosa8](https://kosa8.com): Zero Trust cybersecurity infrastructure for AI agents.** Every agent sealed in its own microVM. Every action verified and recorded.

A [Strands Agents](https://strandsagents.com) sandbox backend for [kosa8 Cloud](https://kosa8.com). `Kosa8Sandbox` implements the Strands `Sandbox` interface, so an agent's `sandbox_shell` and `sandbox_file_editor` tools run in a sealed kosa8 microVM instead of on your machine.

| Language | Package | Directory |
|---|---|---|
| Python | [`strands-kosa8`](https://pypi.org/project/strands-kosa8/) | [`python/`](python) |
| TypeScript | [`strands-kosa8`](https://www.npmjs.com/package/strands-kosa8) | [`typescript/`](typescript) |

## Install

```bash
pip install strands-kosa8          # Python
npm install strands-kosa8          # TypeScript
```

## Configuration

No key yet? Sign up at https://app.kosa8.com/signup?utm_source=strands-kosa8 and pick a plan (from $1 a month, see https://kosa8.com/pricing/).

Set `KOSA8_API_KEY` to a kosa8 Cloud API key from [app.kosa8.com](https://app.kosa8.com) (or run `kosa8 login`). kosa8 Cloud needs a paid plan: pick one at [kosa8.com/pricing](https://kosa8.com/pricing/).

```bash
export KOSA8_API_KEY=k8c_live_...
```

## Quick start

Python:

```python
from strands import Agent
from strands_kosa8 import Kosa8Sandbox

with Kosa8Sandbox(ttl_s=3600) as sandbox:
    agent = Agent(sandbox=sandbox)
    agent("Write fizzbuzz.py in /workspace, run it with python3 and show the output")
```

TypeScript:

```ts
import { Agent } from '@strands-agents/sdk'
import { Kosa8Sandbox } from 'strands-kosa8'

await using sandbox = new Kosa8Sandbox({ ttlS: 3600 })
const agent = new Agent({ sandbox })
await agent.invoke('Write fizzbuzz.py in /workspace, run it with python3 and show the output')
```

The sandbox is created on first use and deleted when it is closed. Files and installed packages last between commands; each command runs in a fresh shell, as with the built-in Docker and SSH sandboxes.

See [python/README.md](python/README.md) and [typescript/README.md](typescript/README.md) for options, how each `Sandbox` method maps to kosa8, limits and tests.

## Why kosa8

- Every sandbox is its own microVM with its own kernel, not a container on a shared host kernel.
- Network egress can be cut off or limited to an allow-list: `internet=False`, `egress_allow=[...]`, `egress_presets=["pypi"]`.
- Org secrets are attached to a sandbox by name, set in the kosa8 dashboard or CLI rather than in your agent code.
- `ttl_s` deletes a sandbox even if your process dies.

Learn more at [kosa8.com](https://kosa8.com) and [docs.kosa8.com](https://docs.kosa8.com).

## License

MIT. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
