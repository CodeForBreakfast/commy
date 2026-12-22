#!/usr/bin/env node
/**
 * Claude Code runs this before each matching commy tool call, because an MCP
 * server is not told which session a call comes from or where that session is
 * working. It leaves both in a file named for the call, which the server takes
 * when the call arrives (`packages/mcp/call-hand-over.ts`).
 *
 * It says nothing back to Claude Code. Auto mode refuses a call whose input a
 * hook changed after review, and a permission decision is the user's to make.
 */

import { mkdirSync, writeFileSync } from 'node:fs'
import { homedir } from 'node:os'
import { join } from 'node:path'
import { text } from 'node:stream/consumers'

interface HookEvent {
  readonly session_id?: unknown
  readonly cwd?: unknown
  readonly tool_use_id?: unknown
}

const nonEmpty = (value: unknown): value is string => typeof value === 'string' && value.length > 0

const parseEvent = (stdin: string): HookEvent => {
  try {
    return (JSON.parse(stdin) as HookEvent | null) ?? {}
  } catch {
    return {}
  }
}

/** The server resolves the same directory, as `commyStateDirConfig('calls')`. */
const callsDirectory = (): string =>
  join(process.env['XDG_STATE_HOME'] || join(homedir(), '.local', 'state'), 'commy', 'calls')

const { session_id, cwd, tool_use_id } = parseEvent(await text(process.stdin))

if (nonEmpty(session_id) && nonEmpty(tool_use_id) && /^[\w-]+$/.test(tool_use_id)) {
  const directory = callsDirectory()
  mkdirSync(directory, { recursive: true, mode: 0o700 })
  writeFileSync(
    join(directory, tool_use_id),
    JSON.stringify({ session_id, ...(nonEmpty(cwd) ? { cwd } : {}) }),
    { mode: 0o600 },
  )
}
