import { afterAll, beforeEach, expect, test } from 'bun:test'
import {
  existsSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  rmSync,
  statSync,
  writeFileSync,
} from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

const HOOK = new URL('./hand-over-call.ts', import.meta.url).pathname
const TOOL_USE_ID = 'toolu_01V6pzk6djJ7hJsonDoSw3x1'

const root = mkdtempSync(join(tmpdir(), 'commy-hand-over-'))
afterAll(() => rmSync(root, { recursive: true, force: true }))

let stateHome = ''
beforeEach(() => {
  stateHome = mkdtempSync(join(root, 'state-'))
})
const callsDir = () => join(stateHome, 'commy', 'calls')

/** Run the hook as Claude Code does and return what it says back to Claude Code. */
const runHook = async (
  stdin: string,
  env: Record<string, string> = { XDG_STATE_HOME: stateHome },
): Promise<string> => {
  const proc = Bun.spawn(['node', HOOK], {
    stdin: 'pipe',
    stdout: 'pipe',
    stderr: 'pipe',
    env: { PATH: process.env['PATH'] ?? '', ...env },
  })
  proc.stdin.write(stdin)
  await proc.stdin.end()
  const [stdout, stderr, exitCode] = await Promise.all([
    new Response(proc.stdout).text(),
    new Response(proc.stderr).text(),
    proc.exited,
  ])
  expect(stderr).toBe('')
  expect(exitCode).toBe(0)
  return stdout
}

const event = (fields: Record<string, unknown> = {}): string =>
  JSON.stringify({
    hook_event_name: 'PreToolUse',
    session_id: 'sess-abcdef',
    cwd: '/home/x/myproject',
    tool_use_id: TOOL_USE_ID,
    tool_input: { channel_name: 'home', body: 'hello' },
    ...fields,
  })

const handedOver = (): unknown => JSON.parse(readFileSync(join(callsDir(), TOOL_USE_ID), 'utf8'))

test('the hook says nothing back, so the call keeps the input that was reviewed', async () => {
  expect(await runHook(event())).toBe('')
})

test('the session id and cwd are left in a file named for the call', async () => {
  await runHook(event())
  expect(readdirSync(callsDir())).toEqual([TOOL_USE_ID])
  expect(handedOver()).toEqual({ session_id: 'sess-abcdef', cwd: '/home/x/myproject' })
})

test('only the user can read what is left', async () => {
  await runHook(event())
  expect(statSync(callsDir()).mode & 0o777).toBe(0o700)
  expect(statSync(join(callsDir(), TOOL_USE_ID)).mode & 0o777).toBe(0o600)
})

test.each([[{ XDG_STATE_HOME: '' }], [{}]])(
  'without a state home set, the file goes under the home directory',
  async (unset) => {
    await runHook(event(), { ...unset, HOME: stateHome })
    expect(readdirSync(join(stateHome, '.local', 'state', 'commy', 'calls'))).toEqual([TOOL_USE_ID])
  },
)

test.each([[undefined], [''], [42]])(
  'a cwd of %p is left out, and the session id is still handed over',
  async (cwd) => {
    await runHook(event({ cwd }))
    expect(handedOver()).toEqual({ session_id: 'sess-abcdef' })
  },
)

test.each([
  ['no session id', event({ session_id: undefined })],
  ['no call id', event({ tool_use_id: undefined })],
  ['a call id that names another directory', event({ tool_use_id: '../escaped' })],
  ['malformed JSON', 'not json'],
  ['JSON that is not an object', 'null'],
])('an event with %s leaves nothing and lets the call go ahead', async (_, stdin) => {
  expect(await runHook(stdin)).toBe('')
  expect(existsSync(join(stateHome, 'commy'))).toBe(false)
})

test('a state home that cannot be written fails the hook without the exit code that blocks a call', async () => {
  const notADirectory = join(stateHome, 'file')
  writeFileSync(notADirectory, '')
  const proc = Bun.spawn(['node', HOOK], {
    stdin: new Blob([event()]),
    stdout: 'pipe',
    stderr: 'pipe',
    env: { PATH: process.env['PATH'] ?? '', XDG_STATE_HOME: notADirectory },
  })
  const [stdout, stderr, exitCode] = await Promise.all([
    new Response(proc.stdout).text(),
    new Response(proc.stderr).text(),
    proc.exited,
  ])
  expect(stdout).toBe('')
  expect(stderr).toContain('ENOTDIR')
  expect(exitCode).toBe(1)
})
