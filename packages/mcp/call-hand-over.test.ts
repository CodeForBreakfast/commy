import { afterAll, beforeEach, expect, test } from 'bun:test'
import {
  chmodSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  rmSync,
  utimesSync,
  writeFileSync,
} from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { NodeServices } from '@effect/platform-node'
import { Effect, FileSystem, Option } from 'effect'
import { type CallHandOver, createCallHandOver } from './call-hand-over.ts'

const root = mkdtempSync(join(tmpdir(), 'commy-call-hand-over-'))
afterAll(() => rmSync(root, { recursive: true, force: true }))

let dir = ''
beforeEach(() => {
  dir = mkdtempSync(join(root, 'calls-'))
})

const withHandOver = <A, E>(use: (handOver: CallHandOver) => Effect.Effect<A, E>): Promise<A> =>
  Effect.runPromise(
    FileSystem.FileSystem.pipe(
      Effect.flatMap((fs) => use(createCallHandOver({ dir, fs }))),
      Effect.provide(NodeServices.layer),
    ),
  )

const leave = (name: string, contents: string) => writeFileSync(join(dir, name), contents)
const metaFor = (toolUseId: string) => ({ 'claudecode/toolUseId': toolUseId, progressToken: 2 })

test('a call takes what was left for it, once', async () => {
  leave('toolu_a', JSON.stringify({ session_id: 'a', cwd: '/a' }))
  leave('toolu_b', JSON.stringify({ session_id: 'b' }))

  expect(await withHandOver((h) => h.take(metaFor('toolu_a')))).toEqual(
    Option.some({ session_id: 'a', cwd: '/a' }),
  )
  expect(readdirSync(dir)).toEqual(['toolu_b'])
  expect(await withHandOver((h) => h.take(metaFor('toolu_a')))).toEqual(Option.none())
})

test.each([
  ['no metadata', undefined],
  ['metadata naming no call', { progressToken: 2 }],
  ['a call nothing was left for', metaFor('toolu_unknown')],
])('%s takes nothing', async (_, meta) => {
  expect(await withHandOver((h) => h.take(meta))).toEqual(Option.none())
})

test('a call id that is a path cannot reach a file outside the directory', async () => {
  const outside = join(root, 'outside')
  writeFileSync(outside, JSON.stringify({ session_id: 'a' }))

  expect(await withHandOver((h) => h.take(metaFor('../outside')))).toEqual(Option.none())
  expect(existsSync(outside)).toBe(true)
})

test('a file that cannot be removed is still taken', async () => {
  leave('toolu_a', JSON.stringify({ session_id: 'a' }))
  chmodSync(dir, 0o500)
  try {
    expect(await withHandOver((h) => h.take(metaFor('toolu_a')))).toEqual(
      Option.some({ session_id: 'a' }),
    )
  } finally {
    chmodSync(dir, 0o700)
  }
})

test('a file that does not hold a session fails the call rather than passing for no session', async () => {
  leave('toolu_a', 'not json')
  const error = await withHandOver((h) => Effect.flip(h.take(metaFor('toolu_a'))))
  expect(error._tag).toBe('SchemaError')
})

test('the sweep removes what calls that never ran left behind, and spares a call still waiting', async () => {
  leave('toolu_abandoned', '{}')
  leave('toolu_waiting', '{}')
  const eightDaysAgo = new Date(Date.now() - 8 * 24 * 60 * 60 * 1000)
  utimesSync(join(dir, 'toolu_abandoned'), eightDaysAgo, eightDaysAgo)

  await withHandOver((h) => h.sweep)
  expect(readdirSync(dir)).toEqual(['toolu_waiting'])
})

test('the sweep has nothing to do before any call has been handed over', async () => {
  rmSync(dir, { recursive: true })
  await withHandOver((h) => h.sweep)
  expect(existsSync(dir)).toBe(false)
  mkdirSync(dir)
})
