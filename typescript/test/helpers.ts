/** Test helpers: a `setsid` shim for hosts without one, and a scripted Strands model. */

import { execFileSync } from 'node:child_process'
import * as fs from 'node:fs'
import * as os from 'node:os'
import * as path from 'node:path'
import { Model } from '@strands-agents/sdk'

// util-linux `setsid`, for hosts without one (macOS): a new session, forking first if already a group leader.
const SETSID = `#!/usr/bin/env python3
import os, sys
try:
    os.setsid()
except OSError:
    if os.fork():
        os._exit(0)
    os.setsid()
os.execvp(sys.argv[1], sys.argv[1:])
`

export function setsidDir(): string | undefined {
  try {
    execFileSync('sh', ['-c', 'command -v setsid'], { stdio: 'ignore' })
    return undefined
  } catch {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'k8bin-'))
    fs.writeFileSync(path.join(dir, 'setsid'), SETSID, { mode: 0o755 })
    return dir
  }
}

type Turn = { text: string } | { tool: string; id: string; input: Record<string, unknown> }

/** A Strands model that answers with prepared turns, one per model call. */
export class ScriptedModel extends Model {
  calls = 0
  constructor(private readonly turns: Turn[]) {
    super()
  }

  updateConfig(): void {}

  getConfig(): { modelId: string } {
    return { modelId: 'scripted' }
  }

  async *stream(): AsyncGenerator<any> {
    const turn = this.turns[this.calls++]
    if (!turn) throw new Error('the scripted model ran out of turns')
    yield { type: 'modelMessageStartEvent', role: 'assistant' }
    if ('text' in turn) {
      yield { type: 'modelContentBlockStartEvent' }
      yield { type: 'modelContentBlockDeltaEvent', delta: { type: 'textDelta', text: turn.text } }
      yield { type: 'modelContentBlockStopEvent' }
      yield { type: 'modelMessageStopEvent', stopReason: 'endTurn' }
    } else {
      yield { type: 'modelContentBlockStartEvent', start: { type: 'toolUseStart', name: turn.tool, toolUseId: turn.id } }
      yield { type: 'modelContentBlockDeltaEvent', delta: { type: 'toolUseInputDelta', input: JSON.stringify(turn.input) } }
      yield { type: 'modelContentBlockStopEvent' }
      yield { type: 'modelMessageStopEvent', stopReason: 'toolUse' }
    }
  }
}

/** toolUseId -> the tool result block (as JSON) the agent recorded. */
export function toolResults(messages: unknown[]): Record<string, { status: string; text: string }> {
  const out: Record<string, { status: string; text: string }> = {}
  for (const message of JSON.parse(JSON.stringify(messages)) as Array<{ content?: unknown[] }>) {
    for (const block of (message.content ?? []) as Array<Record<string, any>>) {
      if (block.type === 'toolResultBlock' || block.toolResult) {
        const b = block.toolResult ?? block
        out[b.toolUseId] = { status: b.status, text: JSON.stringify(b.content) }
      }
    }
  }
  return out
}
