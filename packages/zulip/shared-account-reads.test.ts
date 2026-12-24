/**
 * What the history reads that name no channel find through the shared account:
 * every public channel, whether or not it is in them, and each private channel
 * it is in.
 */

import { expect } from 'bun:test'
import {
  type ChannelName,
  decodeBotNameSync,
  decodeChannelNameSync,
  decodeMessageBodySync,
  decodeTimestampSync,
  type InboundEvent,
} from '@commy/core/ports'
import { effectTest } from '@commy/testing/effect-test'
import { Array as Arr, Effect, Redacted, Ref } from 'effect'
import { HttpClient } from 'effect/http'
import { zulipAdapter } from './adapter.ts'
import { makeInProcessRealm } from './in-process-realm.ts'

const PUBLIC: ChannelName = decodeChannelNameSync('lobby')
const PRIVATE: ChannelName = decodeChannelNameSync('back-room')
const EVER = decodeTimestampSync(0)

const setUp = Effect.gen(function* () {
  const realm = yield* makeInProcessRealm
  yield* realm.addChannel(PUBLIC)
  yield* realm.addPrivateChannel(PRIVATE)
  const historyReads = yield* Ref.make(0)
  const client = HttpClient.make((request, url) =>
    (request.method === 'GET' && url.pathname === '/api/v1/messages'
      ? Ref.update(historyReads, (n) => n + 1)
      : Effect.void
    ).pipe(Effect.andThen(realm.client.execute(request))),
  )
  const seat = yield* zulipAdapter({
    realmUrl: realm.url,
    minterEmail: realm.minter.email,
    minterApiKey: Redacted.make(realm.minter.apiKey),
  }).pipe(Effect.provideService(HttpClient.HttpClient, client))
  yield* seat.identity.acquire(decodeBotNameSync('seat'))
  return { realm, seat, historyReads }
})

const bodiesOf = (events: ReadonlyArray<InboundEvent>) =>
  events.flatMap((e) => (e.kind === 'message-posted' ? [String(e.message.body)] : []))

effectTest(
  'catch-up returns a private channel the shared account is in among the public ones, in the order posted',
  () =>
    Effect.gen(function* () {
      const { realm, seat } = yield* setUp
      yield* realm.post(PUBLIC, 'one')
      yield* realm.post(PRIVATE, 'two')
      yield* realm.post(PUBLIC, 'three')
      yield* realm.post(PRIVATE, 'four')
      expect(bodiesOf(yield* seat.inbox.replay(EVER))).toEqual(['one', 'two', 'three', 'four'])
    }),
)

effectTest('recent threads include a private channel the shared account is in', () =>
  Effect.gen(function* () {
    const { realm, seat } = yield* setUp
    yield* realm.post(PUBLIC, 'in the open')
    yield* realm.post(PRIVATE, 'between us')
    const poster = (yield* seat.history.readChannel(PUBLIC, {}))[0]?.sender.id
    if (poster === undefined) return yield* Effect.die('the public post is missing')
    const threads = yield* seat.history.recentThreads(poster)
    expect(threads.map((t) => t.channel).sort()).toEqual([PRIVATE, PUBLIC])
  }),
)

effectTest(
  'recent threads leave out a private thread older than the posts they look back over',
  () =>
    Effect.gen(function* () {
      const { realm, seat } = yield* setUp
      const second = decodeChannelNameSync('second')
      yield* realm.addChannel(second)
      yield* realm.post(PRIVATE, 'long ago')
      yield* realm.post(second, 'more recent')
      yield* Effect.forEach(Arr.range(1, 50), (n) => realm.post(PUBLIC, `newest ${n}`))
      const poster = (yield* seat.history.readChannel(PUBLIC, {}))[0]?.sender.id
      if (poster === undefined) return yield* Effect.die('the public posts are missing')
      const threads = yield* seat.history.recentThreads(poster)
      expect(threads.map((t) => t.channel)).toEqual([PUBLIC])
    }),
)

effectTest('reads that name no channel cost the same however many channels there are', () =>
  Effect.gen(function* () {
    const { realm, seat, historyReads } = yield* setUp
    const me = yield* seat.identity.currentIdentity()
    const spent = Effect.gen(function* () {
      yield* Ref.set(historyReads, 0)
      yield* seat.inbox.replay(EVER)
      yield* seat.history.recentThreads(me.id)
      return yield* Ref.get(historyReads)
    })
    const post = (channel: ChannelName) =>
      seat.publisher.post(channel, decodeMessageBodySync('hello'))
    yield* post(PUBLIC)
    const forOne = yield* spent
    for (const n of Arr.range(1, 20)) {
      const channel = decodeChannelNameSync(`room-${n}`)
      yield* realm.addChannel(channel)
      yield* post(channel)
    }
    expect(yield* spent).toBe(forOne)
  }),
)
