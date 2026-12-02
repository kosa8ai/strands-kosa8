/** Unit tests for Kosa8Sandbox against the mocked kosa8 API (test/fake-kosa8.ts). */

import * as fs from 'node:fs'
import * as os from 'node:os'
import * as path from 'node:path'
import { Kosa8ApiError } from '@kosa8/sdk'
import { Agent, SandboxAbortError, SandboxIsADirectoryError, SandboxPathNotFoundError, SandboxTimeoutError } from '@strands-agents/sdk'
import { PosixShellSandbox, Sandbox, type ExecutionResult, type StreamChunk } from '@strands-agents/sdk/sandbox'
import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import { Kosa8Sandbox, type Kosa8SandboxOptions } from '../src/index.js'
import { FakeKosa8 } from './fake-kosa8.js'
import { ScriptedModel, setsidDir, toolResults } from './helpers.js'

const shim = setsidDir()
let fake: FakeKosa8
let tmp: string
let ws: string
const open: Kosa8Sandbox[] = []

function make(options: Kosa8SandboxOptions = {}): Kosa8Sandbox {
  const sb = new Kosa8Sandbox({ cloud: fake.cloud(), workingDir: ws, runDir: path.join(tmp, 'run'), ...options })
  open.push(sb)
  return sb
}

beforeEach(() => {
  fake = new FakeKosa8(shim)
  tmp = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'strands-kosa8-')))
  ws = path.join(tmp, 'workspace')
})

afterEach(async () => {
  for (const sb of open.splice(0)) await sb.close().catch(() => undefined)
  fake.reap()
  fs.rmSync(tmp, { recursive: true, force: true })
})

async function collect(it: AsyncIterable<StreamChunk | ExecutionResult>): Promise<Array<StreamChunk | ExecutionResult>> {
  const out: Array<StreamChunk | ExecutionResult> = []
  for await (const c of it) out.push(c)
  return out
}

describe('construction and lifecycle', () => {
  it('is a Strands sandbox', () => {
    const sb = new Kosa8Sandbox({ apiKey: 'k8c_live_fakefakefakefakefake' })
    expect(sb).toBeInstanceOf(PosixShellSandbox)
    expect(sb).toBeInstanceOf(Sandbox)
  })

  it('rejects bad options', () => {
    expect(() => new Kosa8Sandbox({ apiKey: 'k8c_live_x', workingDir: 'rel' })).toThrow(/absolute/)
    expect(() => new Kosa8Sandbox({ apiKey: 'k8c_live_x', onClose: 'boom' as never })).toThrow(/onClose/)
    expect(() => new Kosa8Sandbox({ apiKey: 'k8c_live_x', env: { 'BAD KEY': '1' } })).toThrow(/environment variable/)
  })

  it('creates lazily with options and deletes on close', async () => {
    const sb = make({ ttlS: 600, size: '2x4', internet: false, egressAllow: ['pypi.org'], egressPresets: ['pypi'], labels: { purpose: 'test' } })
    expect(sb.sandboxId).toBeUndefined()
    expect(fake.count('POST', '/v1/sandboxes')).toBe(0)
    expect((await sb.execute('echo hi')).stdout).toBe('hi\n')
    const box = fake.sandboxes.get(sb.sandboxId!)!
    expect(box.createBody.template).toBe('python')
    expect(box.createBody.ttl_s).toBe(600)
    expect(box.createBody.egress).toEqual({ internet: false, allow: ['pypi.org'], presets: ['pypi'] })
    expect(fs.statSync(ws).isDirectory()).toBe(true)
    await sb.execute('true')
    expect(fake.count('POST', '/v1/sandboxes')).toBe(1)
    await sb.close()
    expect(box.state).toBe('deleted')
    await sb.close()
    await expect(sb.execute('true')).rejects.toThrow(/closed/)
  })

  it('creates one sandbox under concurrent first use', async () => {
    const sb = make()
    const results = await Promise.all([0, 1, 2, 3].map((i) => sb.execute(`echo ${i}`)))
    expect(results.map((r) => r.stdout)).toEqual(['0\n', '1\n', '2\n', '3\n'])
    expect(fake.count('POST', '/v1/sandboxes')).toBe(1)
  })

  it('attaches to an existing sandbox and keeps it', async () => {
    const owner = make({ onClose: 'keep' })
    await owner.start()
    const sid = owner.sandboxId!
    await owner.close()
    const attached = make({ sandboxId: sid })
    expect((await attached.execute('echo ok')).stdout).toBe('ok\n')
    await attached.close()
    expect(fake.sandboxes.get(sid)!.state).toBe('running')
    const sleeper = make({ sandboxId: sid, onClose: 'sleep' })
    await sleeper.start()
    await sleeper.close()
    expect(fake.sandboxes.get(sid)!.state).toBe('sleeping')
    expect(fake.count('POST', '/v1/sandboxes')).toBe(1)
  })

  it('propagates a create refusal', async () => {
    fake.fail('POST', '/v1/sandboxes', 402, 'payment_required')
    const sb = make()
    const err = await sb.execute('true').catch((e: unknown) => e)
    expect(err).toBeInstanceOf(Kosa8ApiError)
    expect((err as Kosa8ApiError).status).toBe(402)
  })
})

describe('execute', () => {
  it('reports exit code and both streams', async () => {
    const r = await make().execute('echo out; echo err >&2; exit 3')
    expect([r.exitCode, r.stdout, r.stderr]).toEqual([3, 'out\n', 'err\n'])
  })

  it('streams chunks then the result', async () => {
    const chunks = await collect(make().executeStreaming('printf a; printf b >&2'))
    expect(chunks[0]).toEqual({ type: 'streamChunk', data: 'a', streamType: 'stdout' })
    expect(chunks[1]).toEqual({ type: 'streamChunk', data: 'b', streamType: 'stderr' })
    expect(chunks.at(-1)).toMatchObject({ type: 'executionResult', exitCode: 0 })
  })

  it('uses workingDir and a cwd override', async () => {
    const sb = make()
    expect((await sb.execute('pwd -P')).stdout.trim()).toBe(ws)
    fs.mkdirSync(path.join(ws, 'sub'))
    expect((await sb.execute('pwd -P', { cwd: 'sub' })).stdout.trim()).toBe(path.join(ws, 'sub'))
  })

  it('applies constructor and call env', async () => {
    const sb = make({ env: { A: 'init', B: 'init' } })
    const r = await sb.execute('echo "$A $B $C"', { env: { B: 'call', C: `it's "quoted" $HOME` } })
    expect(r.stdout).toBe(`init call it's "quoted" $HOME\n`)
    await expect(sb.execute('true', { env: { '1BAD': 'x' } })).rejects.toThrow(/environment variable/)
  })

  it('keeps output byte exact and handles large output and commands', async () => {
    const sb = make()
    expect((await sb.execute("printf 'l1\\nl2\\n'")).stdout).toBe('l1\nl2\n')
    expect((await sb.execute("head -c 700000 /dev/zero | tr '\\0' x")).stdout.length).toBe(700000)
    expect((await sb.execute(`printf %s '${'y'.repeat(80_000)}' | wc -c`)).stdout.trim()).toBe('80000')
  })

  it('times out and kills the command', async () => {
    const sb = make()
    const start = Date.now()
    await expect(sb.execute('sleep 30; echo late > late.txt', { timeout: 1 })).rejects.toBeInstanceOf(SandboxTimeoutError)
    expect(Date.now() - start).toBeLessThan(15_000)
    await new Promise((r) => setTimeout(r, 500))
    expect(fs.existsSync(path.join(ws, 'late.txt'))).toBe(false)
  })

  it('aborts before start without an exec', async () => {
    const sb = make()
    await sb.start()
    const before = fake.execBodies.length
    const ac = new AbortController()
    ac.abort()
    await expect(sb.execute('echo never', { signal: ac.signal })).rejects.toBeInstanceOf(SandboxAbortError)
    expect(fake.execBodies.length).toBe(before)
  })

  it('aborts and kills a running command', async () => {
    const sb = make()
    await sb.start()
    const ac = new AbortController()
    setTimeout(() => ac.abort(), 800)
    await expect(sb.execute('sleep 20; echo late > late.txt', { signal: ac.signal })).rejects.toBeInstanceOf(SandboxAbortError)
    await new Promise((r) => setTimeout(r, 500))
    expect(fs.existsSync(path.join(ws, 'late.txt'))).toBe(false)
  })

  it('runs python code', async () => {
    const r = await make().executeCode('import sys\nprint(2 + 2)\nprint("e", file=sys.stderr)', 'python3')
    expect([r.exitCode, r.stdout, r.stderr]).toEqual([0, '4\n', 'e\n'])
  })
})

describe('files', () => {
  it('writes and reads text and binary', async () => {
    const sb = make()
    await sb.writeText(path.join(ws, 'a/b/hello.txt'), 'héllo\n')
    expect(fs.readFileSync(path.join(ws, 'a/b/hello.txt'), 'utf8')).toBe('héllo\n')
    expect(await sb.readText(path.join(ws, 'a/b/hello.txt'))).toBe('héllo\n')
    const blob = new Uint8Array(2560).map((_, i) => i % 256)
    await sb.writeFile('bin/blob.dat', blob)
    expect(Buffer.from(await sb.readFile('bin/blob.dat')).equals(Buffer.from(blob))).toBe(true)
    expect((await sb.execute('cat a/b/hello.txt')).stdout).toBe('héllo\n')
  })

  it('uses the streamed endpoint for large files', async () => {
    const sb = make()
    fake.maxFileBytes = 1024
    const mod = await import('../src/sandbox.js')
    expect(mod.PLAIN_FILE_LIMIT).toBe(8 * 1024 * 1024)
    // Reads past the plain limit fall back to the streamed endpoint.
    fs.mkdirSync(path.join(ws, 'deep'), { recursive: true })
    fs.writeFileSync(path.join(ws, 'deep/big.bin'), Buffer.alloc(5000, 7))
    await sb.start()
    expect((await sb.readFile('deep/big.bin')).length).toBe(5000)
    expect(fake.count('GET', '/files/raw')).toBe(1)
  })

  it('maps read errors', async () => {
    const sb = make()
    await expect(sb.readFile('missing.txt')).rejects.toBeInstanceOf(SandboxPathNotFoundError)
    fs.mkdirSync(path.join(ws, 'adir'), { recursive: true })
    await expect(sb.readFile('adir')).rejects.toBeInstanceOf(SandboxIsADirectoryError)
  })

  it('lists directories', async () => {
    const sb = make()
    await sb.writeText('proj/main.py', 'print(1)\n')
    await sb.writeText('proj/.hidden', 'x')
    await sb.execute('mkdir -p proj/pkg')
    const entries = Object.fromEntries((await sb.listFiles('proj')).map((e) => [e.name, e]))
    expect(Object.keys(entries).sort()).toEqual(['.hidden', 'main.py', 'pkg'])
    expect(entries['main.py']).toEqual({ name: 'main.py', isDir: false, size: 9 })
    expect(entries.pkg).toEqual({ name: 'pkg', isDir: true })
    await expect(sb.listFiles('nope')).rejects.toBeInstanceOf(SandboxPathNotFoundError)
    await expect(sb.listFiles('proj/main.py')).rejects.toBeInstanceOf(SandboxPathNotFoundError)
  })

  it('removes files', async () => {
    const sb = make()
    await sb.writeText('gone.txt', 'bye')
    await sb.removeFile('gone.txt')
    expect(fs.existsSync(path.join(ws, 'gone.txt'))).toBe(false)
    await expect(sb.removeFile('gone.txt')).rejects.toBeInstanceOf(SandboxPathNotFoundError)
    await sb.writeText('full/f.txt', 'x')
    await expect(sb.removeFile('full')).rejects.toBeInstanceOf(SandboxIsADirectoryError)
  })
})

describe('Strands integration', () => {
  it('vends sandbox_shell and sandbox_file_editor', () => {
    const tools = new Kosa8Sandbox({ apiKey: 'k8c_live_fakefakefakefakefake' }).getTools()
    expect(tools.map((t) => t.name)).toEqual(['sandbox_file_editor', 'sandbox_shell'])
    expect(tools[1]!.description).toContain('kosa8')
  })

  it('runs an agent whose tools execute in the sandbox', async () => {
    const sb = make()
    const model = new ScriptedModel([
      { tool: 'sandbox_shell', id: 't1', input: { command: 'python3 -c "print(2+2)"' } },
      { tool: 'sandbox_file_editor', id: 't2', input: { command: 'create', path: path.join(ws, 'note.txt'), file_text: 'from the agent\n' } },
      { tool: 'sandbox_shell', id: 't3', input: { command: 'cat note.txt' } },
      { text: 'done' },
    ])
    const agent = new Agent({ model, sandbox: sb, printer: false })
    const result = await agent.invoke('go')
    expect(String(result).trim()).toBe('done')
    const results = toolResults(agent.messages)
    expect(results.t1!.status).toBe('success')
    expect(results.t1!.text).toContain('4')
    expect(results.t2!.status).toBe('success')
    expect(results.t3!.text).toContain('from the agent')
    expect(fs.readFileSync(path.join(ws, 'note.txt'), 'utf8')).toBe('from the agent\n')
    const sid = sb.sandboxId!
    await sb.close()
    expect(fake.sandboxes.get(sid)!.state).toBe('deleted')
  })
})
