/** The shared contract's tests for IdentityPort. */

import { expect, test } from 'bun:test'
import {
  decodeBotNameSync,
  decodeChannelNameSync,
  decodeDisplayNameSync,
  decodeMessageBodySync,
  UnknownIdentity,
} from '@commy/core/ports'
import { Cause, Effect, Exit, Option } from 'effect'
import type { ContractEnv } from '../contract.ts'

export const identityContract = (env: () => ContractEnv): void => {
  test('identity.resolve returns the identity for a known seeded peer', () =>
    Effect.runPromise(
      Effect.gen(function* () {
        const alice = yield* env().seedAgent('alice')
        const found = yield* env().comms.identity.resolve(alice.name)
        expect(Option.getOrUndefined(found)?.id).toEqual(alice.id)
      }),
    ))
  test('identity.resolve returns undefined for an unknown name', () =>
    Effect.runPromise(
      Effect.gen(function* () {
        const found = yield* env().comms.identity.resolve(decodeDisplayNameSync('does-not-exist'))
        expect(Option.isNone(found)).toBe(true)
      }),
    ))
  test('identity.resolve returns undefined for a deactivated agent', () =>
    Effect.runPromise(
      Effect.gen(function* () {
        const deactivateAgent = env().deactivateAgent
        if (deactivateAgent === undefined) return
        const gone = yield* env().seedAgent('alice')
        yield* deactivateAgent(gone)
        const found = yield* env().comms.identity.resolve(gone.name)
        expect(Option.isNone(found)).toBe(true)
      }),
    ))
  test('identity.acquire on the bound name is idempotent — returns the same identity', () =>
    Effect.runPromise(
      Effect.gen(function* () {
        const me = yield* env().comms.identity.currentIdentity()
        const result = yield* env().comms.identity.acquire(decodeBotNameSync(me.name))
        expect(result.identity.id).toEqual(me.id)
        expect(result.identity.name).toEqual(me.name)
      }),
    ))
  test('identity.acquire on a different name rejects when already bound', () =>
    Effect.runPromise(
      Effect.gen(function* () {
        const me = yield* env().comms.identity.currentIdentity()
        const otherName = decodeBotNameSync(`${me.name}-conflict`)
        const exit = yield* Effect.exit(env().comms.identity.acquire(otherName))
        expect(Exit.isFailure(exit)).toBe(true)
      }),
    ))
  test('identity.release on an unauthenticated adapter is a no-op (does not throw)', () =>
    Effect.runPromise(
      Effect.gen(function* () {
        const build = env().newUnacquiredAdapter
        if (build === undefined) return
        const fresh = yield* build()
        yield* fresh.identity.release()
      }),
    ))
  test('identity.release then identity.acquire(name) rebinds the adapter to that name', () =>
    Effect.runPromise(
      Effect.gen(function* () {
        const build = env().newUnacquiredAdapter
        if (build === undefined) return
        const fresh = yield* build()
        const current = yield* env().comms.identity.currentIdentity()
        const rawName = `${current.name}-cycle`
        const acquireName = decodeBotNameSync(rawName)
        yield* fresh.identity.acquire(acquireName)
        const before = yield* fresh.identity.currentIdentity()
        expect(before.name).toEqual(decodeDisplayNameSync(rawName))
        yield* fresh.identity.release()
        yield* fresh.identity.acquire(acquireName)
        const after = yield* fresh.identity.currentIdentity()
        expect(after.name).toEqual(decodeDisplayNameSync(rawName))
      }),
    ))
  test('identity.acquire on a deactivated agent brings it back under its old id', () =>
    Effect.runPromise(
      Effect.gen(function* () {
        const build = env().newUnacquiredAdapter
        const deactivateAgent = env().deactivateAgent
        if (build === undefined || deactivateAgent === undefined) return
        const current = yield* env().comms.identity.currentIdentity()
        const name = decodeBotNameSync(`${current.name}-returning`)
        const first = yield* (yield* build()).identity.acquire(name)
        yield* deactivateAgent(first.identity)
        const again = yield* (yield* build()).identity.acquire(name)
        expect(again.identity.id).toEqual(first.identity.id)
        const found = yield* env().comms.identity.resolve(first.identity.name)
        expect(Option.getOrUndefined(found)?.id).toEqual(first.identity.id)
        const agents = yield* env().comms.directory.listAgents()
        expect(agents.map((a) => a.id)).toContain(first.identity.id)
      }),
    ))
  test("identity.acquire of an active agent's name binds to that agent's id", () =>
    Effect.runPromise(
      Effect.gen(function* () {
        const build = env().newUnacquiredAdapter
        if (build === undefined) return
        const current = yield* env().comms.identity.currentIdentity()
        const existing = yield* env().seedAgent(`${current.name}-active`)
        const fresh = yield* build()
        const acquired = yield* fresh.identity.acquire(decodeBotNameSync(existing.name))
        expect(acquired.identity.id).toEqual(existing.id)
        expect(yield* fresh.identity.currentIdentity()).toEqual(acquired.identity)
        const agents = yield* env().comms.directory.listAgents()
        expect(agents.filter((a) => a.id === existing.id)).toHaveLength(1)
      }),
    ))
  test('identity.acquire of a name differing only by case from an existing agent is refused', () =>
    Effect.runPromise(
      Effect.gen(function* () {
        const build = env().newUnacquiredAdapter
        if (build === undefined) return
        const existing = yield* env().seedAgent('alice-probe')
        const exit = yield* Effect.exit(
          (yield* build()).identity.acquire(decodeBotNameSync('ALICE-PROBE')),
        )
        expect(Exit.isFailure(exit) && Option.isSome(Cause.findErrorOption(exit.cause))).toBe(true)
        const agents = yield* env().comms.directory.listAgents()
        expect(
          agents.filter((a) => a.name.toLowerCase() === existing.name.toLowerCase()),
        ).toHaveLength(1)
      }),
    ))
  test("identity.acquire of a human member's name is refused", () =>
    Effect.runPromise(
      Effect.gen(function* () {
        const build = env().newUnacquiredAdapter
        const seedHuman = env().seedHuman
        if (build === undefined || seedHuman === undefined) return
        const human = yield* seedHuman('Alice Example')
        const exit = yield* Effect.exit(
          (yield* build()).identity.acquire(decodeBotNameSync(human.name)),
        )
        expect(Exit.isFailure(exit) && Option.isSome(Cause.findErrorOption(exit.cause))).toBe(true)
        const agents = yield* env().comms.directory.listAgents()
        expect(agents.filter((a) => a.name === human.name)).toHaveLength(0)
      }),
    ))
  for (const { release, expected, label } of [
    { release: undefined, expected: false, label: 'an ephemeral release takes' },
    { release: { persistent: true }, expected: true, label: 'a persistent release leaves' },
  ]) {
    test(`identity.release: ${label} the agent in the directory`, () =>
      Effect.runPromise(
        Effect.gen(function* () {
          const build = env().newUnacquiredAdapter
          if (build === undefined) return
          const current = yield* env().comms.identity.currentIdentity()
          const fresh = yield* build()
          const { identity } = yield* fresh.identity.acquire(
            decodeBotNameSync(`${current.name}-released`),
          )
          yield* fresh.identity.release(release)
          const found = yield* env().comms.identity.resolve(identity.name)
          expect(Option.isSome(found)).toBe(expected)
          const agents = yield* env().comms.directory.listAgents()
          expect(agents.map((a) => a.id).includes(identity.id)).toBe(expected)
        }),
      ))
  }
  test('identity.acquire binds the adapter to the identity it returns', () =>
    Effect.runPromise(
      Effect.gen(function* () {
        const build = env().newUnacquiredAdapter
        if (build === undefined) return
        const fresh = yield* build()
        const current = yield* env().comms.identity.currentIdentity()
        const acquired = yield* fresh.identity.acquire(decodeBotNameSync(`${current.name}-cycle`))
        expect(yield* fresh.identity.currentIdentity()).toEqual(acquired.identity)
      }),
    ))
  test('identity.currentIdentity dies before the adapter has acquired', () =>
    Effect.runPromise(
      Effect.gen(function* () {
        const build = env().newUnacquiredAdapter
        if (build === undefined) return
        const fresh = yield* build()
        const exit = yield* Effect.exit(fresh.identity.currentIdentity())
        expect(Exit.isFailure(exit) && Cause.hasDies(exit.cause)).toBe(true)
      }),
    ))
  test('identity.release clears the binding — currentIdentity then dies', () =>
    Effect.runPromise(
      Effect.gen(function* () {
        yield* env().comms.identity.release()
        const exit = yield* Effect.exit(env().comms.identity.currentIdentity())
        expect(Exit.isFailure(exit) && Cause.hasDies(exit.cause)).toBe(true)
      }),
    ))
  test('identity.release({ persistent: true }) still clears the binding', () =>
    Effect.runPromise(
      Effect.gen(function* () {
        yield* env().comms.identity.release({ persistent: true })
        const exit = yield* Effect.exit(env().comms.identity.currentIdentity())
        expect(Exit.isFailure(exit) && Cause.hasDies(exit.cause)).toBe(true)
      }),
    ))
  test('concurrent identity.acquire of different names on a fresh adapter binds exactly one', () =>
    Effect.runPromise(
      Effect.gen(function* () {
        const build = env().newUnacquiredAdapter
        if (build === undefined) return
        const fresh = yield* build()
        const current = yield* env().comms.identity.currentIdentity()
        const names = ['a', 'b', 'c', 'd'].map((suffix) =>
          decodeBotNameSync(`${current.name}-${suffix}`),
        )
        // Unbounded is safe here: an adapter binds at most once, so at most one
        // acquire reaches the substrate's mint path.
        const exits = yield* Effect.forEach(
          names,
          (name) => Effect.exit(fresh.identity.acquire(name)),
          {
            concurrency: 'unbounded',
          },
        )
        const bound = exits.filter(Exit.isSuccess).map((exit) => exit.value.identity)
        expect(bound).toEqual([yield* fresh.identity.currentIdentity()])
      }),
    ))
  test('identity.acquire fails with UnknownIdentity for a name the substrate cannot bind', () =>
    Effect.runPromise(
      Effect.gen(function* () {
        const target = env().unacquirableName
        const build = env().newUnacquiredAdapter
        if (target === undefined || build === undefined) return
        const fresh = yield* build()
        const error = yield* Effect.flip(fresh.identity.acquire(decodeBotNameSync(target)))
        expect(error).toBeInstanceOf(UnknownIdentity)
      }),
    ))
  const postHello = (): Effect.Effect<unknown, unknown> => {
    const channel = env().seedChannel('credential-check')
    return channel.pipe(
      Effect.flatMap((ref) => env().comms.publisher.post(ref.name, decodeMessageBodySync('hello'))),
    )
  }
  test('identity.credentialRejected is false while the bound credential has not been refused', () =>
    Effect.runPromise(
      Effect.gen(function* () {
        yield* postHello()
        expect(yield* env().comms.identity.credentialRejected()).toBe(false)
      }),
    ))
  test('identity.credentialRejected stays false when a write is refused for another reason', () =>
    Effect.runPromise(
      Effect.gen(function* () {
        yield* Effect.flip(
          env().comms.publisher.post(
            decodeChannelNameSync('no-such-channel'),
            decodeMessageBodySync('hello'),
          ),
        )
        expect(yield* env().comms.identity.credentialRejected()).toBe(false)
      }),
    ))
  test('identity.credentialRejected is true once the substrate has refused the bound credential', () =>
    Effect.runPromise(
      Effect.gen(function* () {
        const revoke = env().revokeBoundCredential
        if (revoke === undefined) return
        const ref = yield* env().seedChannel('credential-check')
        yield* revoke()
        yield* Effect.flip(env().comms.publisher.post(ref.name, decodeMessageBodySync('hello')))
        expect(yield* env().comms.identity.credentialRejected()).toBe(true)
      }),
    ))
  test('identity.credentialRejected clears when the seat releases and binds again', () =>
    Effect.runPromise(
      Effect.gen(function* () {
        const revoke = env().revokeBoundCredential
        if (revoke === undefined) return
        const me = yield* env().comms.identity.currentIdentity()
        const ref = yield* env().seedChannel('credential-check')
        yield* revoke()
        yield* Effect.flip(env().comms.publisher.post(ref.name, decodeMessageBodySync('hello')))
        yield* env().comms.identity.release()
        yield* env().comms.identity.acquire(decodeBotNameSync(me.name))
        expect(yield* env().comms.identity.credentialRejected()).toBe(false)
      }),
    ))
}
