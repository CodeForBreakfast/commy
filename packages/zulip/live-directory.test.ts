import { expect, test } from 'bun:test'
import { decodeDisplayNameSync, decodeIdentityIdSync, type Identity } from '@commy/core/ports'
import { Effect } from 'effect'
import { afterUserChange, type UsersById } from './live-directory.ts'

const ALICE: Identity = {
  id: decodeIdentityIdSync('5'),
  name: decodeDisplayNameSync('Alice Example'),
  kind: 'human',
}
const USERS: UsersById = new Map([[5, ALICE]])

const after = (event: unknown): UsersById => Effect.runSync(afterUserChange(USERS, event))

test('a user who joins is known by name and kind', () => {
  const users = after({ op: 'add', person: { user_id: 9, full_name: 'helper', is_bot: true } })
  expect(users.get(9)).toEqual({
    id: decodeIdentityIdSync('9'),
    name: decodeDisplayNameSync('helper'),
    kind: 'agent',
  })
  expect(users.get(5)).toEqual(ALICE)
})

test('a renamed user keeps their identity under the new name', () => {
  const users = after({ op: 'update', person: { user_id: 5, full_name: 'Alice Renamed' } })
  expect(users.get(5)).toEqual({ ...ALICE, name: decodeDisplayNameSync('Alice Renamed') })
})

test('a change that says nothing about who a user is leaves them as they were', () => {
  expect(after({ op: 'update', person: { user_id: 5, is_active: false } })).toBe(USERS)
  expect(after({ op: 'update', person: { user_id: 404, is_active: false } })).toBe(USERS)
})

test('a user the seat lacked is known by as much as each later change says', () => {
  const renamed = after({ op: 'update', person: { user_id: 9, full_name: 'helper' } })
  expect(renamed.get(9)).toEqual({
    id: decodeIdentityIdSync('9'),
    name: decodeDisplayNameSync('helper'),
    kind: 'unknown',
  })
  const added = Effect.runSync(
    afterUserChange(renamed, {
      op: 'add',
      person: { user_id: 9, full_name: 'helper', is_bot: true },
    }),
  )
  expect(added.get(9)).toMatchObject({ kind: 'agent' })
})
