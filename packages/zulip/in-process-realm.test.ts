import { expect } from 'bun:test'
import { effectTest } from '@commy/testing/effect-test'
import { settleUnderTestClock } from '@commy/testing/test-clock'
import { Duration, Effect, Exit, Schema } from 'effect'
import { HttpClient } from 'effect/http'
import { TestClock } from 'effect/testing'
import { ApiKey, BotEmail, makeZulipHttp, ZulipApiError, type ZulipHttp } from './http.ts'
import { makeInProcessRealm } from './in-process-realm.ts'

const success = Schema.Struct({ result: Schema.Literal('success') })
const sent = Schema.Struct({ id: Schema.Int })
const registered = Schema.Struct({ queue_id: Schema.String, last_event_id: Schema.Int })
const polled = Schema.Struct({
  events: Schema.Array(Schema.Struct({ id: Schema.Int, type: Schema.String })),
})
const createdBot = Schema.Struct({ api_key: Schema.String })
const page = Schema.Struct({ messages: Schema.Array(Schema.Struct({ id: Schema.Int })) })

const minterHttp = Effect.gen(function* () {
  const realm = yield* makeInProcessRealm
  const http = yield* makeZulipHttp({
    realmUrl: realm.url,
    email: realm.minter.email,
    apiKey: realm.minter.apiKey,
  }).pipe(Effect.provideService(HttpClient.HttpClient, realm.client))
  return { realm, http }
})

effectTest('the messages endpoint returns the newest page oldest-first', () =>
  Effect.gen(function* () {
    const { http } = yield* minterHttp
    yield* http.post('/users/me/subscriptions', success, {
      subscriptions: JSON.stringify([{ name: 'lobby' }]),
    })
    const ids = yield* Effect.forEach(['first', 'second', 'third'], (content) =>
      http
        .post('/messages', sent, { type: 'channel', to: 'lobby', topic: 'design', content })
        .pipe(Effect.map((res) => res.id)),
    )
    const res = yield* http.get('/messages', page, {
      anchor: 'newest',
      num_before: 2,
      num_after: 0,
      narrow: JSON.stringify([{ operator: 'channel', operand: 'lobby' }]),
    })
    expect(res.messages.map((m) => m.id)).toEqual(ids.slice(1))
  }),
)

effectTest('a read that names no channel finds only messages its caller received', () =>
  Effect.gen(function* () {
    const { realm, http } = yield* minterHttp
    yield* http.post('/users/me/subscriptions', success, {
      subscriptions: JSON.stringify([{ name: 'lobby' }]),
    })
    const { id } = yield* http.post('/messages', sent, {
      type: 'channel',
      to: 'lobby',
      topic: 'design',
      content: 'before the latecomer',
    })
    const bot = yield* http.post('/bots', createdBot, {
      full_name: 'latecomer',
      short_name: 'latecomer',
    })
    const latecomer = yield* makeZulipHttp({
      realmUrl: realm.url,
      email: yield* BotEmail('latecomer-bot@zulip.example.com'),
      apiKey: yield* ApiKey(bot.api_key),
    }).pipe(Effect.provideService(HttpClient.HttpClient, realm.client))
    const idsFound = (reader: ZulipHttp, narrow: ReadonlyArray<object>) =>
      reader
        .get('/messages', page, {
          anchor: id,
          num_before: 0,
          num_after: 0,
          narrow: JSON.stringify(narrow),
        })
        .pipe(Effect.map((res) => res.messages.map((m) => m.id)))

    expect(yield* idsFound(http, [])).toEqual([id])
    expect(yield* idsFound(latecomer, [])).toEqual([])
    expect(yield* idsFound(latecomer, [{ operator: 'channel', operand: 'lobby' }])).toEqual([id])
    const byId = yield* latecomer.get(`/messages/${id}`, Schema.Struct({ message: sent }))
    expect(byId.message.id).toBe(id)
  }),
)

effectTest('a read with an is:dm term finds only messages its caller received', () =>
  Effect.gen(function* () {
    const { realm, http } = yield* minterHttp
    yield* realm.addChannel('lobby')
    yield* realm.post('lobby', 'the minter never joined')
    const found = (narrow: ReadonlyArray<object>) =>
      http
        .get('/messages', page, {
          anchor: 'newest',
          num_before: 10,
          num_after: 0,
          narrow: JSON.stringify(narrow),
        })
        .pipe(Effect.map((res) => res.messages.length))
    const lobby = { operator: 'channel', operand: 'lobby' }
    const everyPublicChannel = { operator: 'channels', operand: 'public' }
    const dms = { operator: 'is', operand: 'dm' }
    const notDms = { ...dms, negated: true }

    expect(yield* found([lobby])).toBe(1)
    expect(yield* found([everyPublicChannel])).toBe(1)
    expect(yield* found([dms])).toBe(0)
    expect(yield* found([notDms])).toBe(0)
    expect(yield* found([lobby, notDms])).toBe(0)
    expect(yield* found([everyPublicChannel, notDms])).toBe(0)

    yield* http.post('/users/me/subscriptions', success, {
      subscriptions: JSON.stringify([{ name: 'lobby' }]),
    })
    yield* realm.post('lobby', 'the minter is here now')
    expect(yield* found([lobby])).toBe(2)
    expect(yield* found([lobby, notDms])).toBe(1)
  }),
)

effectTest('a private channel is read only by its subscribers, and is not one of the public', () =>
  Effect.gen(function* () {
    const { realm, http } = yield* minterHttp
    yield* realm.addPrivateChannel('back-room')
    yield* realm.post('back-room', 'between us')
    const bot = yield* http.post('/bots', createdBot, {
      full_name: 'outsider',
      short_name: 'outsider',
    })
    const outsider = yield* makeZulipHttp({
      realmUrl: realm.url,
      email: yield* BotEmail('outsider-bot@zulip.example.com'),
      apiKey: yield* ApiKey(bot.api_key),
    }).pipe(Effect.provideService(HttpClient.HttpClient, realm.client))
    const found = (reader: ZulipHttp, narrow: ReadonlyArray<object>) =>
      reader
        .get('/messages', page, {
          anchor: 'newest',
          num_before: 10,
          num_after: 0,
          narrow: JSON.stringify(narrow),
        })
        .pipe(Effect.map((res) => res.messages.map((m) => m.id)))
    const backRoom = [{ operator: 'channel', operand: 'back-room' }]

    const ids = yield* found(http, backRoom)
    expect(ids).toHaveLength(1)
    expect(yield* found(http, [{ operator: 'channels', operand: 'public' }])).toEqual([])
    expect(yield* found(outsider, backRoom)).toEqual([])
    expect(yield* Effect.flip(outsider.get(`/messages/${ids[0]}`, success))).toMatchObject({
      status: 400,
    })
  }),
)

effectTest('a bot posts to a private channel while its owner is in it', () =>
  Effect.gen(function* () {
    const { realm, http } = yield* minterHttp
    yield* realm.addPrivateChannel('back-room')
    const { api_key } = yield* http.post('/bots', createdBot, {
      full_name: 'helper',
      short_name: 'helper',
    })
    const bot = yield* makeZulipHttp({
      realmUrl: realm.url,
      email: yield* BotEmail('helper-bot@zulip.example.com'),
      apiKey: yield* ApiKey(api_key),
    }).pipe(Effect.provideService(HttpClient.HttpClient, realm.client))
    const post = bot.post('/messages', sent, {
      type: 'channel',
      to: 'back-room',
      topic: 'design',
      content: 'from the bot',
    })

    yield* post
    yield* http.delete('/users/me/subscriptions', success, {
      subscriptions: JSON.stringify(['back-room']),
    })
    expect(yield* Effect.flip(post)).toMatchObject({ status: 400, code: 'BAD_REQUEST' })
  }),
)

effectTest('a request under a wrong key is refused as Zulip refuses it', () =>
  Effect.gen(function* () {
    const { realm } = yield* minterHttp
    const impostor = yield* makeZulipHttp({
      realmUrl: realm.url,
      email: realm.minter.email,
      apiKey: yield* ApiKey('not-the-key'),
    }).pipe(Effect.provideService(HttpClient.HttpClient, realm.client))
    const error = yield* Effect.flip(impostor.get('/users', success))
    expect(error).toBeInstanceOf(ZulipApiError)
    expect(error).toMatchObject({ status: 401, code: 'INVALID_API_KEY' })
  }),
)

effectTest(
  'an idle long-poll answers with a heartbeat',
  () =>
    Effect.gen(function* () {
      const { http } = yield* minterHttp
      const queue = yield* http.post('/register', registered, {
        event_types: JSON.stringify(['message']),
      })
      const res = yield* settleUnderTestClock(
        http.get('/events', polled, {
          queue_id: queue.queue_id,
          last_event_id: queue.last_event_id,
        }),
        Duration.seconds(1),
        60,
      )
      expect(res.events).toEqual([{ id: queue.last_event_id + 1, type: 'heartbeat' }])
    }),
  { layer: TestClock.layer() },
)

effectTest('a queue refuses a position it has pruned past, and one it never held', () =>
  Effect.gen(function* () {
    const { http } = yield* minterHttp
    yield* http.post('/users/me/subscriptions', success, {
      subscriptions: JSON.stringify([{ name: 'lobby' }]),
    })
    const queue = yield* http.post('/register', registered, {
      event_types: JSON.stringify(['message']),
    })
    const pollFrom = (lastEventId: number) =>
      http.get('/events', polled, {
        queue_id: queue.queue_id,
        last_event_id: lastEventId,
        dont_block: true,
      })
    yield* http.post('/messages', sent, {
      type: 'channel',
      to: 'lobby',
      topic: 'design',
      content: 'first',
    })
    const [first] = (yield* pollFrom(queue.last_event_id)).events
    expect(first).toMatchObject({ id: queue.last_event_id + 1 })
    expect((yield* pollFrom(queue.last_event_id + 1)).events).toEqual([])

    const pruned = yield* Effect.flip(pollFrom(queue.last_event_id))
    expect(pruned).toMatchObject({ status: 400, code: 'BAD_REQUEST' })
    const neverHeld = yield* Effect.flip(pollFrom(queue.last_event_id + 9))
    expect(neverHeld).toMatchObject({ status: 400, code: 'BAD_REQUEST' })
  }),
)

effectTest(
  'only a poll that waits keeps a queue from idling out',
  () =>
    Effect.gen(function* () {
      const { http } = yield* minterHttp
      const survivesAfter = (firstPoll: 'waits' | 'returns at once') =>
        Effect.gen(function* () {
          const queue = yield* http.post('/register', registered, {
            event_types: JSON.stringify(['message']),
            idle_queue_timeout: 100,
          })
          const poll = (wait: boolean) =>
            http.get('/events', polled, {
              queue_id: queue.queue_id,
              last_event_id: queue.last_event_id,
              ...(wait ? {} : { dont_block: true }),
            })
          yield* TestClock.adjust(Duration.seconds(60))
          yield* Effect.forkChild(poll(firstPoll === 'waits'))
          yield* TestClock.adjust(Duration.seconds(60))
          return Exit.isSuccess(yield* Effect.exit(poll(false)))
        })
      expect(yield* survivesAfter('waits')).toBe(true)
      expect(yield* survivesAfter('returns at once')).toBe(false)
    }).pipe(Effect.scoped),
  { layer: TestClock.layer() },
)

const rendered = Schema.Struct({ rendered: Schema.String })
const members = Schema.Struct({
  members: Schema.Array(Schema.Struct({ user_id: Schema.Int, full_name: Schema.String })),
})

effectTest('a name|id mention renders only when the name matches the member exactly', () =>
  Effect.gen(function* () {
    const { http } = yield* minterHttp
    const self = (yield* http.get('/users', members)).members.find((m) => m.full_name === 'Minter')
    if (self === undefined) return yield* Effect.die('the minter is not in the member list')
    const render = (name: string) =>
      http
        .post('/messages/render', rendered, { content: `@**${name}|${self.user_id}** hi` })
        .pipe(Effect.map((res) => res.rendered))
    expect(yield* render(self.full_name)).toContain(`data-user-id="${self.user_id}"`)
    expect(yield* render(self.full_name.toUpperCase())).not.toContain('data-user-id')
  }),
)

effectTest("a bot's owner may reactivate it while no active user holds its name", () =>
  Effect.gen(function* () {
    const { http } = yield* minterHttp
    const minted = Schema.Struct({ user_id: Schema.Int })
    const mint = (shortName: string) =>
      http
        .post('/bots', minted, { full_name: 'returning-bot', short_name: shortName, bot_type: 1 })
        .pipe(Effect.map((res) => res.user_id))
    const first = yield* mint('returning-a')
    yield* http.delete(`/bots/${first}`, success)
    yield* http.post(`/users/${first}/reactivate`, success, {})
    yield* http.delete(`/bots/${first}`, success)
    yield* mint('returning-b')
    const error = yield* Effect.flip(http.post(`/users/${first}/reactivate`, success, {}))
    expect(error.message).toContain('already an active bot named')
  }),
)

effectTest(
  'an upload nobody has posted is served only to its owner, and to anyone once its owner posts it',
  () =>
    Effect.gen(function* () {
      const { realm, http: minter } = yield* minterHttp
      const minted = Schema.Struct({ user_id: Schema.Int, api_key: Schema.String })
      const bot = yield* minter.post('/bots', minted, {
        full_name: 'uploader',
        short_name: 'uploader',
        bot_type: 1,
      })
      const uploader = yield* makeZulipHttp({
        realmUrl: realm.url,
        email: yield* BotEmail('uploader-bot@zulip.example.com'),
        apiKey: yield* ApiKey(bot.api_key),
      }).pipe(Effect.provideService(HttpClient.HttpClient, realm.client))
      const bytes = new Uint8Array([1, 2, 3])
      const uploaded = yield* uploader.uploadRaw('notes.txt', bytes)

      expect((yield* uploader.downloadRaw(uploaded.url)).data).toEqual(bytes)
      expect(yield* Effect.flip(minter.downloadRaw(uploaded.url))).toMatchObject({ status: 403 })

      yield* uploader.post('/users/me/subscriptions', success, {
        subscriptions: JSON.stringify([{ name: 'lobby' }]),
      })
      yield* uploader.post('/messages', sent, {
        type: 'channel',
        to: 'lobby',
        topic: 'files',
        content: `[notes.txt](${uploaded.url})`,
      })
      expect((yield* minter.downloadRaw(uploaded.url)).data).toEqual(bytes)
    }),
)
