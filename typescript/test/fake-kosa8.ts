/**
 * A mocked kosa8 Cloud API for the unit tests, plugged into `Kosa8Cloud` as its `fetch`.
 *
 * Commands really run on this machine through `sh` (the same wrapper scripts the package sends to
 * kosa8), and the files API reads and writes real paths, so tests point `workingDir` and `runDir`
 * at a temporary directory. Error answers copy what kosa8 Cloud sends.
 */

import { spawn, type ChildProcess } from 'node:child_process'
import { randomUUID } from 'node:crypto'
import * as fs from 'node:fs'
import * as path from 'node:path'
import { Kosa8Cloud } from '@kosa8/sdk'

export const API_KEY = 'k8c_live_fakefakefakefakefake'
export const BASE_URL = 'https://fake.kosa8.test'

interface FakeBox {
  id: string
  state: string
  createBody: Record<string, unknown>
}

export class FakeKosa8 {
  sandboxes = new Map<string, FakeBox>()
  calls: Array<[string, string]> = []
  execBodies: Array<{ cmd: string[]; env?: string[] }> = []
  maxFileBytes = 8 * 1024 * 1024
  faults = new Map<string, Array<[number, string]>>()
  private procs = new Set<ChildProcess>()

  constructor(private readonly pathPrefix?: string) {}

  cloud(): Kosa8Cloud {
    return new Kosa8Cloud({ apiKey: API_KEY, baseUrl: BASE_URL, fetch: this.fetch as typeof fetch })
  }

  fail(method: string, suffix: string, status: number, code = 'host_failed', times = 1): void {
    const key = `${method} ${suffix}`
    const list = this.faults.get(key) ?? []
    for (let i = 0; i < times; i++) list.push([status, code])
    this.faults.set(key, list)
  }

  count(method: string, suffix: string): number {
    return this.calls.filter(([m, p]) => m === method && p.endsWith(suffix)).length
  }

  reap(): void {
    for (const proc of this.procs) {
      if (proc.exitCode === null && proc.pid) {
        try {
          process.kill(-proc.pid, 'SIGKILL')
        } catch {
          // gone
        }
      }
    }
  }

  private json(status: number, body: unknown): Response {
    return new Response(JSON.stringify(body), { status, headers: { 'content-type': 'application/json' } })
  }

  private error(status: number, code: string, message = code): Response {
    return this.json(status, { error: code, message })
  }

  private entry(p: string): Record<string, unknown> {
    const st = fs.lstatSync(p)
    const type = st.isDirectory() ? 'dir' : st.isSymbolicLink() ? 'symlink' : 'file'
    return { name: path.basename(p), path: p, type, size: type === 'dir' ? 0 : st.size, mode: st.mode & 0o777 }
  }

  fetch = async (input: string | URL | Request, init?: RequestInit): Promise<Response> => {
    const url = new URL(typeof input === 'string' ? input : input instanceof URL ? input.href : input.url)
    const method = (init?.method ?? 'GET').toUpperCase()
    this.calls.push([method, url.pathname])
    for (const [key, queue] of this.faults) {
      const [m, suffix] = key.split(' ') as [string, string]
      if (m === method && url.pathname.endsWith(suffix) && queue.length > 0) {
        const [status, code] = queue.shift()!
        return this.error(status, code)
      }
    }
    let body: Uint8Array | undefined
    if (init?.body !== undefined && init.body !== null) {
      body = typeof init.body === 'string' ? Buffer.from(init.body) : new Uint8Array(await new Response(init.body).arrayBuffer())
    }
    return this.route(method, url, body)
  }

  private async route(method: string, url: URL, body?: Uint8Array): Promise<Response> {
    const p = url.pathname
    if (p === '/v1/sandboxes' && method === 'POST') {
      const data = JSON.parse(Buffer.from(body ?? '{}').toString() || '{}') as Record<string, unknown>
      const box: FakeBox = { id: `sbx_${randomUUID().replace(/-/g, '').slice(0, 16)}`, state: 'running', createBody: data }
      this.sandboxes.set(box.id, box)
      return this.json(201, { sandbox: { id: box.id, state: box.state } })
    }
    const m = /^\/v1\/sandboxes\/([^/]+)(\/.*)?$/.exec(p)
    if (!m) return this.error(404, 'not_found', `no route ${p}`)
    const box = this.sandboxes.get(decodeURIComponent(m[1]!))
    if (!box || box.state === 'deleted') return this.error(404, 'not_found', 'no such sandbox')
    const rest = m[2] ?? ''
    const fp = url.searchParams.get('path') ?? ''

    if (rest === '' && method === 'GET') return this.json(200, { sandbox: { id: box.id, state: box.state } })
    if (rest === '' && method === 'DELETE') {
      box.state = 'deleted'
      return this.json(200, { deleted: true })
    }
    if (rest === '/sleep' && method === 'POST') {
      box.state = 'sleeping'
      return this.json(200, { sandbox: { id: box.id, state: box.state } })
    }
    if (rest === '/exec' && method === 'POST') {
      box.state = 'running'
      return this.exec(JSON.parse(Buffer.from(body ?? '{}').toString()) as { cmd: string[]; env?: string[] })
    }
    if ((rest === '/files' || rest === '/files/raw') && method === 'GET') {
      if (!fs.existsSync(fp)) return this.error(404, 'not_found', `could not read ${fp}: no such file: ${fp}`)
      if (fs.statSync(fp).isDirectory()) return this.error(400, 'bad_request', `could not read ${fp}: ${fp} is a folder; list it instead`)
      const data = fs.readFileSync(fp)
      if (rest === '/files' && data.length > this.maxFileBytes) return this.error(413, 'too_large', 'the file is too large for this endpoint')
      return new Response(data, { status: 200, headers: { 'content-type': 'application/octet-stream' } })
    }
    if ((rest === '/files' || rest === '/files/raw') && method === 'PUT') {
      const data = body ?? new Uint8Array()
      if (rest === '/files' && data.length > this.maxFileBytes) return this.error(413, 'too_large')
      if (fs.existsSync(fp) && fs.statSync(fp).isDirectory()) return this.error(400, 'bad_request', `could not write ${fp}: ${fp} is a folder`)
      if (rest === '/files') fs.mkdirSync(path.dirname(fp), { recursive: true })
      else if (!fs.existsSync(path.dirname(fp))) return this.error(404, 'not_found', 'no such directory')
      fs.writeFileSync(fp, data)
      return this.json(200, { file: this.entry(fp) })
    }
    if (rest === '/files/list' && method === 'GET') {
      if (!fs.existsSync(fp)) return this.error(404, 'not_found', `could not list ${fp}: no such file: ${fp}`)
      if (!fs.statSync(fp).isDirectory()) return this.json(200, { files: [this.entry(fp)] })
      return this.json(200, { files: fs.readdirSync(fp).sort().map((n) => this.entry(path.join(fp, n))) })
    }
    if (rest === '/files/mkdir' && method === 'POST') {
      const dir = (JSON.parse(Buffer.from(body ?? '{}').toString()) as { path: string }).path
      fs.mkdirSync(dir, { recursive: true })
      return this.json(200, { file: this.entry(dir) })
    }
    if (rest === '/files' && method === 'DELETE') {
      if (!fs.existsSync(fp)) return this.error(404, 'not_found', `could not remove ${fp}: no such file: ${fp}`)
      if (fs.statSync(fp).isDirectory()) {
        if (fs.readdirSync(fp).length > 0 && url.searchParams.get('recursive') !== '1') {
          return this.error(400, 'bad_request', `could not remove ${fp}: ${fp} is a folder with files in it`)
        }
        fs.rmSync(fp, { recursive: true })
      } else {
        fs.unlinkSync(fp)
      }
      return this.json(200, { removed: fp })
    }
    return this.error(404, 'not_found', `no route ${method} ${p}`)
  }

  private exec(data: { cmd: string[]; env?: string[] }): Promise<Response> {
    this.execBodies.push(data)
    const env: Record<string, string> = { PATH: process.env.PATH ?? '/usr/bin:/bin', HOME: process.env.HOME ?? '/tmp', LC_ALL: 'C' }
    if (this.pathPrefix) env.PATH = `${this.pathPrefix}:${env.PATH}`
    for (const item of data.env ?? []) {
      const i = item.indexOf('=')
      env[item.slice(0, i)] = item.slice(i + 1)
    }
    const [cmd, ...args] = data.cmd as [string, ...string[]]
    return new Promise((resolve) => {
      const proc = spawn(cmd, args, { env, cwd: '/', detached: true, stdio: ['ignore', 'pipe', 'pipe'] })
      this.procs.add(proc)
      const out: Buffer[] = []
      const err: Buffer[] = []
      proc.stdout!.on('data', (d: Buffer) => out.push(d))
      proc.stderr!.on('data', (d: Buffer) => err.push(d))
      proc.on('close', (code) => {
        this.procs.delete(proc)
        resolve(this.json(200, { exit: code, stdout: Buffer.concat(out).toString('utf8'), stderr: Buffer.concat(err).toString('utf8') }))
      })
    })
  }
}
