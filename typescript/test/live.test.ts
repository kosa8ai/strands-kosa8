/**
 * Live tier: real kosa8 Cloud sandboxes. Skipped unless KOSA8_API_KEY is set.
 * Every sandbox gets a short lifetime (ttlS) and a label, and is deleted when its test ends.
 */

import { randomBytes } from 'node:crypto'
import { Kosa8Cloud, Kosa8NotFoundError } from '@kosa8/sdk'
import { Agent, SandboxAbortError, SandboxIsADirectoryError, SandboxPathNotFoundError, SandboxTimeoutError } from '@strands-agents/sdk'
import { describe, expect, it } from 'vitest'
import { Kosa8Sandbox } from '../src/index.js'
import { ScriptedModel, toolResults } from './helpers.js'

const LIVE = Boolean(process.env.KOSA8_API_KEY)
const GONE = ['deleted', 'deleting', 'stopped', 'stopping', 'gone']

function live(): Kosa8Sandbox {
  return new Kosa8Sandbox({ ttlS: 600, labels: { purpose: 'strands-kosa8-tests' } })
}

async function stateOf(id: string): Promise<string> {
  try {
    return (await new Kosa8Cloud().sandboxes.get(id)).state as string
  } catch (err) {
    if (err instanceof Kosa8NotFoundError) return 'gone'
    throw err
  }
}

describe.skipIf(!LIVE)('kosa8 Cloud (live)', () => {
  it('runs commands and files, then deletes', { timeout: 300_000 }, async () => {
    const sb = live()
    try {
      const r = await sb.execute('python3 -c "print(2+2)"')
      expect([r.exitCode, r.stdout]).toEqual([0, '4\n'])
      await sb.writeText('/workspace/notes/hello.txt', 'hello from strands-kosa8\n')
      expect(await sb.readText('/workspace/notes/hello.txt')).toBe('hello from strands-kosa8\n')
      const files = Object.fromEntries((await sb.listFiles('notes')).map((e) => [e.name, e]))
      expect(files['hello.txt']).toEqual({ name: 'hello.txt', isDir: false, size: 25 })
      await expect(sb.readFile('notes/missing.txt')).rejects.toBeInstanceOf(SandboxPathNotFoundError)
      await expect(sb.readFile('notes')).rejects.toBeInstanceOf(SandboxIsADirectoryError)
      await sb.removeFile('notes/hello.txt')
      await expect(sb.readFile('notes/hello.txt')).rejects.toBeInstanceOf(SandboxPathNotFoundError)

      const big = randomBytes(9 * 1024 * 1024)
      await sb.writeFile('big/deep/data.bin', big)
      expect(Buffer.from(await sb.readFile('big/deep/data.bin')).equals(big)).toBe(true)

      expect((await sb.execute('pwd && echo "$G"', { cwd: 'big', env: { G: 'hi' } })).stdout).toBe('/workspace/big\nhi\n')
      await expect(sb.execute('sleep 30; touch late-t', { timeout: 2 })).rejects.toBeInstanceOf(SandboxTimeoutError)
      const ac = new AbortController()
      setTimeout(() => ac.abort(), 2000)
      await expect(sb.execute('sleep 30; touch late-c', { signal: ac.signal })).rejects.toBeInstanceOf(SandboxAbortError)
      await new Promise((r) => setTimeout(r, 3000))
      expect((await sb.execute('ls late-* 2>/dev/null | wc -l')).stdout.trim()).toBe('0')
    } finally {
      const id = sb.sandboxId
      await sb.close()
      if (id) expect(GONE).toContain(await stateOf(id))
    }
  })

  it('runs a Strands agent whose tools execute in kosa8', { timeout: 300_000 }, async () => {
    const sb = live()
    try {
      const model = new ScriptedModel([
        { tool: 'sandbox_shell', id: 't1', input: { command: 'python3 -c "print(2+2)"' } },
        { tool: 'sandbox_file_editor', id: 't2', input: { command: 'create', path: '/workspace/agent.txt', file_text: 'written by the agent\n' } },
        { tool: 'sandbox_file_editor', id: 't3', input: { command: 'view', path: '/workspace/agent.txt' } },
        { text: 'done' },
      ])
      const agent = new Agent({ model, sandbox: sb, printer: false })
      const result = await agent.invoke('Compute 2+2 in Python, then write and read a file.')
      expect(String(result).trim()).toBe('done')
      const results = toolResults(agent.messages)
      expect(results.t1!.status).toBe('success')
      expect(results.t1!.text).toContain('4')
      expect(results.t2!.status).toBe('success')
      expect(results.t3!.text).toContain('written by the agent')
    } finally {
      const id = sb.sandboxId
      await sb.close()
      if (id) expect(GONE).toContain(await stateOf(id))
    }
  })
})
