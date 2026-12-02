/**
 * Run one command in a kosa8 Cloud sandbox over buffered exec requests.
 *
 * kosa8 Cloud holds a buffered exec to 90 seconds and returns its output as text. To give Strands
 * Agents commands of any length and byte-exact output, a command runs like this (the same scripts
 * as the Python package, `strands_kosa8/_exec.py`):
 *
 * - One request starts a POSIX `sh` wrapper in the background and returns at once.
 * - Further requests wait for the wrapper, each for at most `WAIT_S` seconds.
 * - The wrapper starts the command in a process group of its own, with stdin at EOF and
 *   stdout/stderr redirected to files in a per-command run directory.
 * - `timeout` is enforced inside the sandbox by a watchdog that kills the process group.
 *   Aborting the call sends one more exec that kills it.
 * - The wrapper prints a status line and the two outputs in base64; output too large for one
 *   answer is read back in chunks. A command too large for one request body is staged in a file.
 */

import { randomUUID } from 'node:crypto'

/** The API takes a 64 KiB JSON body per exec; past this the command is staged in a file. */
export const BODY_LIMIT = 56_000
/** Raw bytes the wrapper may print inline (base64 grows them by a third). */
export const INLINE_BYTES = 512 * 1024
export const CHUNK_BYTES = 384 * 1024
/** Bytes of each stream kept from one command. */
export const MAX_CAPTURE_BYTES = 16 * 1024 * 1024
export const STAGE_CHUNK_BYTES = 30_000
/** Seconds past `timeout` the client waits for the in-sandbox watchdog before it gives up itself. */
export const SERVER_GRACE_S = 15
/** Seconds one wait request polls for the wrapper to finish (under the 90 s buffered exec limit). */
export const WAIT_S = 50
export const KILL_TIMEOUT_MS = 15_000

const ENV_NAME_RE = /^[A-Za-z_][A-Za-z0-9_]*$/

const RUN =
  'r=$K8_RUN; c=$K8_CMD; cf=$K8_CMDFILE; w=$K8_CWD; t=$K8_TIMEOUT; n=$K8_INLINE; ' +
  'unset K8_RUN K8_CMD K8_CMDFILE K8_CWD K8_TIMEOUT K8_INLINE; ' +
  'mkdir -p "$r" 2>/dev/null || { echo "K8FAIL cannot create $r"; exit 0; }; ' +
  'cd "$w" 2>/dev/null || { echo "K8FAIL cannot change to $w"; exit 0; }; ' +
  'if [ -n "$cf" ]; then set -- "$cf"; else set -- -c "$c"; fi; ' +
  'if command -v setsid >/dev/null 2>&1; then setsid sh "$@" </dev/null >"$r/o" 2>"$r/e" & ' +
  'else set -m 2>/dev/null; sh "$@" </dev/null >"$r/o" 2>"$r/e" & fi; ' +
  'p=$!; echo "$p" > "$r/pid"; ' +
  'k8k(){ kill -KILL -- -$p 2>/dev/null || kill -KILL $p 2>/dev/null; }; ' +
  "trap 'k8k' TERM HUP INT; " +
  '[ -f "$r/cancel" ] && k8k; ' +
  'wd=; if [ -n "$t" ]; then ( sleep "$t"; : > "$r/to"; k8k ) </dev/null >/dev/null 2>&1 & wd=$!; fi; ' +
  'wait "$p"; rc=$?; ' +
  'while kill -0 "$p" 2>/dev/null && [ ! -f "$r/to" ] && [ ! -f "$r/cancel" ]; do wait "$p"; rc=$?; done; ' +
  '[ -n "$wd" ] && kill "$wd" 2>/dev/null; ' +
  '[ -n "$cf" ] && rm -f "$cf"; ' +
  'to=0; [ -f "$r/to" ] && to=1; ' +
  'os=$(wc -c < "$r/o"); es=$(wc -c < "$r/e"); os=$((os + 0)); es=$((es + 0)); ' +
  'echo "K8RUN $rc $to $os $es"; ' +
  'if [ $((os + es)) -le "$n" ]; then base64 < "$r/o"; echo K8SEP; base64 < "$r/e"; rm -rf "$r"; fi'

const LAUNCH =
  'r=$2; mkdir -p "${r%/*}" 2>/dev/null; rm -f "$r.out" "$r.done"; ' +
  'if command -v setsid >/dev/null 2>&1; then ' +
  'setsid sh -c \'sh -c "$1" k8 >"$2.out" 2>/dev/null; : >"$2.done"\' k8 "$1" "$r" </dev/null >/dev/null 2>&1 & ' +
  'else ( sh -c "$1" k8 >"$r.out" 2>/dev/null; : >"$r.done" ) </dev/null >/dev/null 2>&1 & fi; ' +
  'echo K8STARTED'

const WAIT =
  'r=$1; i=0; while [ ! -f "$r.done" ] && [ "$i" -lt "$2" ]; do sleep 0.1; i=$((i + 1)); done; ' +
  'if [ -f "$r.done" ]; then cat "$r.out"; rm -f "$r.out" "$r.done"; else echo K8WAIT; fi'

const KILL =
  'r=$1; mkdir -p "$r" 2>/dev/null; : > "$r/cancel"; ' +
  'p=$(cat "$r/pid" 2>/dev/null) && [ -n "$p" ] && { kill -KILL -- -"$p" 2>/dev/null || kill -KILL "$p" 2>/dev/null; }; ' +
  'exit 0'

const CHUNK = 'dd if="$1" bs="$2" skip="$3" count=1 2>/dev/null | base64'

const STAGE =
  'd=$K8_DATA; unset K8_DATA; mkdir -p "${1%/*}" || exit 1; ' +
  'if [ "$2" = w ]; then : > "$1" || exit 1; fi; printf %s "$d" | base64 -d >> "$1"'

/** What one kosa8 buffered exec returns. */
export interface ExecAnswer {
  exitCode: number | null
  stdout: string
  stderr: string
}

export type ExecFn = (argv: string[], env: Record<string, string>) => Promise<ExecAnswer>

export interface RunOutput {
  exitCode: number
  stdout: Buffer
  stderr: Buffer
  timedOut: boolean
}

/** The wrapper did not start or answered something this module does not understand. */
export class RunError extends Error {
  override name = 'RunError'
}

/** The command outlived its timeout and the in-sandbox watchdog did not report back in time. */
export class RunTimeout extends Error {
  override name = 'RunTimeout'
}

/** The caller's AbortSignal fired; the command was killed. */
export class RunAborted extends Error {
  override name = 'RunAborted'
}

export function checkEnv(env: Record<string, string> | undefined): Record<string, string> {
  const out: Record<string, string> = {}
  for (const [key, value] of Object.entries(env ?? {})) {
    if (!ENV_NAME_RE.test(key)) throw new Error(`Invalid environment variable name: ${key}`)
    if (key.startsWith('K8_')) throw new Error(`environment variable names starting with K8_ are reserved: ${key}`)
    if (typeof value !== 'string') throw new TypeError(`environment variable ${key} must be a string`)
    out[key] = value
  }
  return out
}

export function decodeB64(text: string): Buffer {
  const cleaned = text.replace(/[^A-Za-z0-9+/=]/g, '')
  return cleaned ? Buffer.from(cleaned, 'base64') : Buffer.alloc(0)
}

export interface RunOptions {
  cwd: string
  env?: Record<string, string> | undefined
  timeout?: number | undefined
  signal?: AbortSignal | undefined
}

/** Runs commands through `execFn` (one buffered exec request per call). */
export class CommandRunner {
  private readonly runRoot: string

  constructor(
    private readonly execFn: ExecFn,
    runRoot: string,
  ) {
    this.runRoot = runRoot.replace(/\/+$/, '') || '/tmp'
  }

  async run(script: string, options: RunOptions): Promise<RunOutput> {
    const { timeout, signal } = options
    if (timeout !== undefined && (!Number.isFinite(timeout) || typeof timeout !== 'number')) {
      throw new Error('timeout must be a finite number of seconds')
    }
    if (signal?.aborted) throw new RunAborted('aborted before start')
    const runDir = `${this.runRoot}/${randomUUID().replace(/-/g, '')}`
    const k8: Record<string, string> = { K8_RUN: runDir, K8_CWD: options.cwd, K8_INLINE: String(INLINE_BYTES), K8_CMD: script }
    let secs: number | undefined
    if (timeout !== undefined) {
      secs = Math.max(1, Math.ceil(timeout))
      k8.K8_TIMEOUT = String(secs)
    }
    const argv = ['/bin/sh', '-c', LAUNCH, 'k8', RUN, runDir]
    const env: Record<string, string> = { ...(options.env ?? {}), ...k8 }

    let onAbort: (() => void) | undefined
    const aborted = new Promise<never>((_, reject) => {
      if (!signal) return
      onAbort = () => reject(new RunAborted('aborted'))
      signal.addEventListener('abort', onAbort, { once: true })
    })
    aborted.catch(() => undefined)
    const work = (async () => {
      const body = JSON.stringify({ cmd: argv, env: Object.entries(env).map(([k, v]) => `${k}=${v}`) })
      if (body.length > BODY_LIMIT) {
        delete env.K8_CMD
        env.K8_CMDFILE = await this.stage(`${runDir}.sh`, Buffer.from(script, 'utf8'))
      }
      const answer = await this.runDetached(argv, env, runDir, secs, signal)
      return this.result(answer, runDir)
    })()
    try {
      return await Promise.race([work, aborted])
    } catch (err) {
      work.catch(() => undefined)
      await this.kill(runDir)
      throw err
    } finally {
      if (signal && onAbort) signal.removeEventListener('abort', onAbort)
    }
  }

  private async runDetached(
    argv: string[],
    env: Record<string, string>,
    runDir: string,
    secs: number | undefined,
    signal: AbortSignal | undefined,
  ): Promise<ExecAnswer> {
    const started = await this.execFn(argv, env)
    if (started.exitCode !== 0 || started.stdout.trim() !== 'K8STARTED') {
      const detail = (started.stderr || started.stdout).trim().slice(0, 300)
      throw new RunError(`kosa8 could not start the command (exit ${started.exitCode}): ${detail}`)
    }
    const deadline = secs === undefined ? undefined : Date.now() + (secs + SERVER_GRACE_S) * 1000
    const wait = ['/bin/sh', '-c', WAIT, 'k8', runDir, String(WAIT_S * 10)]
    for (;;) {
      if (signal?.aborted) throw new RunAborted('aborted')
      const out = await this.execFn(wait, {})
      if (out.exitCode === 0 && out.stdout.trim() === 'K8WAIT') {
        if (deadline !== undefined && Date.now() > deadline) throw new RunTimeout('the command outlived its timeout in the sandbox')
        continue
      }
      return out
    }
  }

  private async result(out: ExecAnswer, runDir: string): Promise<RunOutput> {
    const nl = out.stdout.indexOf('\n')
    const head = nl === -1 ? out.stdout : out.stdout.slice(0, nl)
    const rest = nl === -1 ? '' : out.stdout.slice(nl + 1)
    const fields = head.trim().split(/\s+/)
    if (fields[0] === 'K8FAIL') throw new RunError(`kosa8 could not start the command: ${head.slice(7)}`)
    if (fields.length !== 5 || fields[0] !== 'K8RUN' || out.exitCode !== 0) {
      const detail = (out.stderr || out.stdout).trim().slice(0, 300)
      throw new RunError(`kosa8 returned an unexpected answer for the command (exit ${out.exitCode}): ${detail}`)
    }
    const [exitCode, timedOut, outSize, errSize] = fields.slice(1).map((v) => Number.parseInt(v, 10)) as [number, number, number, number]
    let stdout: Buffer
    let stderr: Buffer
    if (outSize + errSize <= INLINE_BYTES) {
      const sep = rest.indexOf('K8SEP')
      if (sep === -1) throw new RunError('kosa8 returned incomplete command output')
      stdout = decodeB64(rest.slice(0, sep))
      stderr = decodeB64(rest.slice(sep + 5))
    } else {
      try {
        stdout = await this.readBack(`${runDir}/o`, Math.min(outSize, MAX_CAPTURE_BYTES))
        stderr = await this.readBack(`${runDir}/e`, Math.min(errSize, MAX_CAPTURE_BYTES))
      } finally {
        await this.execFn(['rm', '-rf', runDir], {})
      }
    }
    if (stdout.length !== Math.min(outSize, MAX_CAPTURE_BYTES) || stderr.length !== Math.min(errSize, MAX_CAPTURE_BYTES)) {
      throw new RunError('kosa8 returned incomplete command output')
    }
    return { exitCode, stdout, stderr, timedOut: timedOut === 1 }
  }

  private async readBack(path: string, size: number): Promise<Buffer> {
    const parts: Buffer[] = []
    let total = 0
    for (let index = 0; total < size; index++) {
      const out = await this.execFn(['/bin/sh', '-c', CHUNK, 'k8', path, String(CHUNK_BYTES), String(index)], {})
      if (out.exitCode !== 0) throw new RunError(`could not read command output from kosa8: ${out.stderr.trim().slice(0, 300)}`)
      const chunk = decodeB64(out.stdout)
      if (chunk.length === 0) break
      parts.push(chunk)
      total += chunk.length
    }
    return Buffer.concat(parts).subarray(0, size)
  }

  /** Best effort: kill the command's process group. Never throws. */
  async kill(runDir: string): Promise<void> {
    let timer: NodeJS.Timeout | undefined
    try {
      await Promise.race([
        this.execFn(['/bin/sh', '-c', KILL, 'k8', runDir], {}),
        new Promise((resolve) => {
          timer = setTimeout(resolve, KILL_TIMEOUT_MS)
        }),
      ])
    } catch {
      // The caller's own error is what matters.
    } finally {
      if (timer) clearTimeout(timer)
    }
  }

  private async stage(path: string, data: Buffer): Promise<string> {
    for (let index = 0, start = 0; start < Math.max(data.length, 1); index++, start += STAGE_CHUNK_BYTES) {
      const part = data.subarray(start, start + STAGE_CHUNK_BYTES)
      const out = await this.execFn(['/bin/sh', '-c', STAGE, 'k8', path, index === 0 ? 'w' : 'a'], {
        K8_DATA: part.toString('base64'),
      })
      if (out.exitCode !== 0) throw new RunError(`could not stage a large command in the kosa8 sandbox: ${out.stderr.trim().slice(0, 300)}`)
    }
    return path
  }
}
