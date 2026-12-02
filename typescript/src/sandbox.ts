/**
 * `Kosa8Sandbox`: a Strands Agents sandbox backed by a kosa8 Cloud microVM.
 *
 * - `executeStreaming`: a buffered kosa8 exec that starts a small `sh` wrapper and waits for it
 *   (see `exec.ts`), so a command may outlive one 90 s request, `timeout` is enforced inside the
 *   sandbox and an aborted `signal` kills the command's process group.
 * - `executeCodeStreaming`: inherited from `PosixShellSandbox` (code piped to the interpreter).
 * - `readFile`, `writeFile`, `removeFile`, `listFiles`: the kosa8 files API, no shell.
 */

import * as posix from 'node:path/posix'
import {
  Kosa8ApiError,
  Kosa8Cloud,
  Kosa8NotFoundError,
  type CloudCreateOptions,
  type CloudEgressPolicy,
  type CloudSandbox,
  type Kosa8CloudOptions,
} from '@kosa8/sdk'
import {
  SandboxAbortError,
  SandboxIsADirectoryError,
  SandboxPathNotFoundError,
  SandboxPermissionError,
  SandboxTimeoutError,
  type Tool,
} from '@strands-agents/sdk'
import { PosixShellSandbox, type ExecuteOptions, type ExecutionResult, type FileInfo, type StreamChunk } from '@strands-agents/sdk/sandbox'
import { makeFileEditor, DEFAULT_FILE_EDITOR_DESCRIPTION } from '@strands-agents/sdk/vended-tools/file-editor'
import { makeShell, SANDBOX_SHELL_DESCRIPTION } from '@strands-agents/sdk/vended-tools/shell'
import { CommandRunner, RunAborted, RunError, RunTimeout, checkEnv, type ExecAnswer } from './exec.js'

/** Files at or under this size use the plain files endpoint; larger ones use the streamed one. */
export const PLAIN_FILE_LIMIT = 8 * 1024 * 1024

export type OnClose = 'delete' | 'sleep' | 'keep'

export interface Kosa8SandboxOptions {
  /** Attach to an existing kosa8 sandbox (`sbx_...`) instead of creating one. */
  sandboxId?: string
  /** kosa8 Cloud API key. Defaults to `KOSA8_API_KEY`, then the key `kosa8 login` saved. */
  apiKey?: string
  /** API address. Defaults to `KOSA8_CLOUD_URL`, then https://api.kosa8.com. */
  baseUrl?: string
  /** A ready `Kosa8Cloud` client, or options to build one. */
  cloud?: Kosa8Cloud | Kosa8CloudOptions
  /** kosa8 template for a new sandbox. Default `python` (Python 3.12 and a POSIX shell). */
  template?: string
  /** OCI image for a new sandbox, instead of a template. */
  image?: string
  /** vCPU x GiB for a new sandbox, such as `2x4`. */
  size?: string
  /** `us-ash1`, `eu-hel1`, `us` or `eu`. Chosen by kosa8 when unset. */
  region?: string
  /** Lifetime in seconds: kosa8 deletes the sandbox this long after it starts, even if `close()` never runs. Recommended. */
  ttlS?: number
  /** Idle seconds before the sandbox sleeps; the next command wakes it. */
  sleepAfterS?: number
  /** Run every command in one long-lived container. */
  persistent?: boolean
  /** Environment for every command (per-call `env` wins). Sent with each command, never stored on the sandbox. */
  env?: Record<string, string>
  /** `false` turns off the open internet for a new sandbox. */
  internet?: boolean
  /** Hosts a new sandbox may reach. */
  egressAllow?: string[]
  /** Named host sets a new sandbox may reach, such as `pypi`. */
  egressPresets?: string[]
  /** Names of org secrets a new sandbox holds (set in the kosa8 dashboard or CLI). */
  secrets?: string[]
  /** Labels stored on a new sandbox. */
  labels?: Record<string, string>
  /** Name stored on a new sandbox. */
  name?: string
  /** Directory commands start in, created when the sandbox starts. Relative paths resolve against it. Default `/workspace`. */
  workingDir?: string
  /** What `close()` does: `delete` (default for a sandbox this object created), `sleep`, or `keep` (default when attached). */
  onClose?: OnClose
  /** Where the command wrapper keeps its run files inside the sandbox. */
  runDir?: string
}

/**
 * Run a Strands agent's commands and file operations in a kosa8 Cloud microVM sandbox.
 *
 * ```ts
 * import { Agent } from '@strands-agents/sdk'
 * import { Kosa8Sandbox } from 'strands-kosa8'
 *
 * const sandbox = new Kosa8Sandbox({ ttlS: 3600 })
 * try {
 *   const agent = new Agent({ sandbox })
 *   await agent.invoke('Write fizzbuzz.py in /workspace, run it and show the output')
 * } finally {
 *   await sandbox.close()
 * }
 * ```
 */
export class Kosa8Sandbox extends PosixShellSandbox {
  readonly workingDir: string
  onClose: OnClose
  private readonly cloudClient: Kosa8Cloud
  private readonly createOptions: CloudCreateOptions
  private readonly env: Record<string, string>
  private readonly runner: CommandRunner
  private box: CloudSandbox | undefined
  private sandboxIdValue: string | undefined
  private starting: Promise<CloudSandbox> | undefined
  private ready = false
  private closed = false

  constructor(options: Kosa8SandboxOptions = {}) {
    super()
    const workingDir = options.workingDir ?? '/workspace'
    if (!workingDir.startsWith('/')) throw new Error(`workingDir must be an absolute path, got ${workingDir}`)
    if (options.onClose !== undefined && !['delete', 'sleep', 'keep'].includes(options.onClose)) {
      throw new Error(`onClose must be 'delete', 'sleep' or 'keep', got ${String(options.onClose)}`)
    }
    this.workingDir = posix.normalize(workingDir)
    this.env = checkEnv(options.env)
    this.sandboxIdValue = options.sandboxId
    this.onClose = options.onClose ?? (options.sandboxId ? 'keep' : 'delete')
    if (options.cloud instanceof Kosa8Cloud) {
      this.cloudClient = options.cloud
    } else {
      const cloudOptions: Kosa8CloudOptions = { ...(options.cloud ?? {}) }
      if (options.apiKey !== undefined) cloudOptions.apiKey = options.apiKey
      if (options.baseUrl !== undefined) cloudOptions.baseUrl = options.baseUrl
      this.cloudClient = new Kosa8Cloud(cloudOptions)
    }
    const egress: CloudEgressPolicy = {}
    if (options.internet !== undefined) egress.internet = options.internet
    if (options.egressAllow !== undefined) egress.allow = [...options.egressAllow]
    if (options.egressPresets !== undefined) egress.presets = [...options.egressPresets]
    const create: CloudCreateOptions = {}
    if (options.image !== undefined) create.image = options.image
    else create.template = options.template ?? 'python'
    if (options.size !== undefined) create.size = options.size
    if (options.region !== undefined) create.region = options.region
    if (options.ttlS !== undefined) create.ttlS = options.ttlS
    if (options.sleepAfterS !== undefined) create.sleepAfterS = options.sleepAfterS
    if (options.persistent !== undefined) create.persistent = options.persistent
    if (Object.keys(egress).length > 0) create.egress = egress
    if (options.secrets !== undefined) create.secrets = [...options.secrets]
    if (options.labels !== undefined) create.labels = { ...options.labels }
    if (options.name !== undefined) create.name = options.name
    this.createOptions = create
    this.runner = new CommandRunner((argv, env) => this.execRequest(argv, env), options.runDir ?? '/tmp/.strands-kosa8')
  }

  /** The `Kosa8Cloud` client this sandbox uses. */
  get cloud(): Kosa8Cloud {
    return this.cloudClient
  }

  /** The kosa8 sandbox id, or `undefined` before the sandbox is created. */
  get sandboxId(): string | undefined {
    return this.sandboxIdValue
  }

  /** The `CloudSandbox` behind this sandbox, for kosa8 features Strands has no call for. */
  get sandbox(): CloudSandbox | undefined {
    return this.box
  }

  /** Create the kosa8 sandbox (or check the attached one) and its working directory. Idempotent. */
  async start(): Promise<this> {
    await this.ensure()
    return this
  }

  /** Apply `onClose` to the sandbox (delete it by default). A sandbox that is already gone counts as deleted. */
  async close(): Promise<void> {
    if (this.closed) return
    this.closed = true
    const box = this.box ?? (await this.starting?.catch(() => undefined))
    this.box = undefined
    this.ready = false
    if (!box) return
    if (this.onClose === 'delete') {
      try {
        await box.delete()
      } catch (err) {
        if (!(err instanceof Kosa8NotFoundError)) throw err
      }
    } else if (this.onClose === 'sleep') {
      await box.sleep()
    }
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.close()
  }

  private async ensure(): Promise<CloudSandbox> {
    if (this.closed) throw new Error('this Kosa8Sandbox is closed')
    if (this.ready && this.box) return this.box
    if (!this.starting) {
      this.starting = this.startOnce().catch((err: unknown) => {
        this.starting = undefined
        throw err
      })
    }
    return this.starting
  }

  private async startOnce(): Promise<CloudSandbox> {
    let box: CloudSandbox
    if (this.sandboxIdValue) {
      box = await this.cloudClient.sandboxes.get(this.sandboxIdValue)
    } else {
      box = await this.cloudClient.sandboxes.create(this.createOptions)
      this.sandboxIdValue = box.id
    }
    this.box = box
    const out = await box.exec(['mkdir', '-p', '--', this.workingDir], { stream: false })
    if (out.exitCode !== 0) throw new Error(`could not create ${this.workingDir} in kosa8 sandbox ${box.id}: ${out.stderr.trim()}`)
    this.ready = true
    return box
  }

  private async execRequest(argv: string[], env: Record<string, string>): Promise<ExecAnswer> {
    const box = await this.ensure()
    const opts: { env?: Record<string, string>; stream: false } = { stream: false }
    if (Object.keys(env).length > 0) opts.env = env
    return box.exec(argv, opts)
  }

  private abs(path: string): string {
    if (!path) throw new Error('a path is required')
    return posix.normalize(path.startsWith('/') ? path : posix.join(this.workingDir, path))
  }

  // ---- Sandbox interface: execution ----

  async *executeStreaming(command: string, options?: ExecuteOptions): AsyncGenerator<StreamChunk | ExecutionResult, void, undefined> {
    const env = { ...this.env, ...checkEnv(options?.env) }
    const cwd = options?.cwd ? this.abs(options.cwd) : this.workingDir
    const timeout = options?.timeout
    if (options?.signal?.aborted) throw new SandboxAbortError()
    let out
    try {
      out = await this.runner.run(command, { cwd, env, timeout, signal: options?.signal })
    } catch (err) {
      if (err instanceof RunAborted) throw new SandboxAbortError()
      if (err instanceof RunTimeout) throw new SandboxTimeoutError(timeout ?? 0)
      if (err instanceof RunError) throw new Error(err.message, { cause: err })
      throw err
    }
    const stdout = out.stdout.toString('utf8')
    const stderr = out.stderr.toString('utf8')
    if (out.timedOut) throw new SandboxTimeoutError(timeout ?? 0, stdout, stderr)
    if (stdout) yield { type: 'streamChunk', data: stdout, streamType: 'stdout' }
    if (stderr) yield { type: 'streamChunk', data: stderr, streamType: 'stderr' }
    yield { type: 'executionResult', exitCode: out.exitCode, stdout, stderr, outputFiles: [] }
  }

  // ---- Sandbox interface: files (kosa8 files API) ----

  override async readFile(path: string): Promise<Uint8Array> {
    const full = this.abs(path)
    const box = await this.ensure()
    try {
      try {
        return await box.files.read(full)
      } catch (err) {
        if (err instanceof Kosa8ApiError && (err.status === 413 || /too large/i.test(err.message))) return await box.files.readRaw(full)
        throw err
      }
    } catch (err) {
      throw fileError(err, path)
    }
  }

  override async writeFile(path: string, content: Uint8Array): Promise<void> {
    const full = this.abs(path)
    const box = await this.ensure()
    try {
      if (content.byteLength <= PLAIN_FILE_LIMIT) {
        await box.files.write(full, content)
      } else {
        const parent = posix.dirname(full)
        if (parent !== '/') await box.files.mkdir(parent)
        await box.files.writeRaw(full, content)
      }
    } catch (err) {
      throw fileError(err, path)
    }
  }

  override async removeFile(path: string): Promise<void> {
    const full = this.abs(path)
    const box = await this.ensure()
    try {
      await box.files.delete(full)
    } catch (err) {
      throw fileError(err, path)
    }
  }

  override async listFiles(path: string): Promise<FileInfo[]> {
    const full = this.abs(path)
    const box = await this.ensure()
    let entries
    try {
      entries = await box.files.list(full)
    } catch (err) {
      throw fileError(err, path)
    }
    // Listing a file returns the file itself; the interface treats a non-directory as not found.
    const only = entries[0]
    if (entries.length === 1 && only && posix.normalize(String(only.path ?? '')) === full && only.type !== 'dir') {
      throw new SandboxPathNotFoundError(path)
    }
    const out: FileInfo[] = []
    for (const entry of entries) {
      if (!entry.name || entry.name === '.' || entry.name === '..') continue
      const isDir = entry.type === 'dir'
      out.push(isDir || typeof entry.size !== 'number' ? { name: entry.name, isDir } : { name: entry.name, isDir, size: entry.size })
    }
    return out
  }

  // ---- Tool vending ----

  override getTools(): Tool[] {
    const where = `in a kosa8 Cloud microVM sandbox. Working directory: ${this.workingDir}.`
    return [
      makeFileEditor(this, { name: 'sandbox_file_editor', description: `${DEFAULT_FILE_EDITOR_DESCRIPTION} Files are ${where}` }),
      makeShell(this, { name: 'sandbox_shell', description: `${SANDBOX_SHELL_DESCRIPTION} Runs ${where}` }),
    ] as Tool[]
  }
}

function fileError(err: unknown, path: string): Error {
  if (!(err instanceof Kosa8ApiError)) return err instanceof Error ? err : new Error(String(err))
  const message = err.message.toLowerCase()
  if (err instanceof Kosa8NotFoundError || err.status === 404) return new SandboxPathNotFoundError(path, { cause: err })
  if (message.includes('is a folder') || message.includes('is a directory')) return new SandboxIsADirectoryError(path, { cause: err })
  if (err.status === 403 && message.includes('permission')) return new SandboxPermissionError(path, { cause: err })
  return err
}
