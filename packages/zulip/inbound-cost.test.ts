/**
 * What a seat's running event delivery costs the shared reading account.
 *
 * Every seat reads through one minter credential, which the realm rate-limits
 * for all of them together. So anything a seat reads for each event it hears
 * is multiplied by the number of seats listening. These tests run the same
 * activity past one seat and past several, and compare what the minter paid.
 */

import { expect } from 'bun:test'
import { captureLogger } from '@commy/core/logging'
import {
  type ChannelName,
  decodeBotNameSync,
  decodeChannelNameSync,
  decodeEmojiSync,
  decodeMessageBodySync,
  decodeThreadNameSync,
  type EventQueueCursor,
  type InboundEvent,
  type Mention,
  type MessageRef,
} from '@commy/core/ports'
import { awaitEvent, eventQueue } from '@commy/testing/contract/helpers'
import { effectTest } from '@commy/testing/effect-test'
import { webRequestOf } from '@commy/testing/stub-http-client'
import {
  Array as Arr,
  Duration,
  Effect,
  Layer,
  Option,
  type Queue,
  Redacted,
  Ref,
  type Scope,
} from 'effect'
import { Base64 } from 'effect/encoding'
import { HttpClient, HttpClientResponse } from 'effect/http'
import { TestClock } from 'effect/testing'
import { type ZulipAdapter, zulipAdapter } from './adapter.ts'
import { type InProcessRealm, makeInProcessRealm } from './in-process-realm.ts'

const CHANNEL: ChannelName = decodeChannelNameSync('lobby')
const MANY = 5
const QUIET_TEST_CLOCK = Layer.merge(TestClock.layer(), captureLogger([]))

interface Fleet {
  readonly realm: InProcessRealm
  /** What each listening seat has heard. */
  readonly heard: ReadonlyArray<Queue.Queue<InboundEvent>>
  /** A message posted before any seat joined the channel. */
  readonly unseen: MessageRef
  /** An adapter whose own requests are not counted, bound to `name`. */
  readonly speaker: (name: string) => Effect.Effect<ZulipAdapter>
  /** The requests listening seats have sent as the minter since they started. */
  readonly paidByMinter: Effect.Effect<ReadonlyArray<string>>
}

interface SeatTraffic {
  /** Runs once the realm has answered a listening seat. */
  readonly afterRequest?: (realm: InProcessRealm, request: Request) => Effect.Effect<void>
  /** Whether the realm is down for this request. */
  readonly isDown?: (request: Request) => Effect.Effect<boolean>
}

const isRequest = (request: Request, method: string, path: string): boolean =>
  request.method === method && new URL(request.url).pathname === `/api/v1${path}`

const isSingleMessageRead = (request: Request): boolean =>
  request.method === 'GET' && /^\/api\/v1\/messages\/\d+$/.test(new URL(request.url).pathname)

/** The realm's client, noting each request sent with the minter's credential. */
const countingMinter = (
  realm: InProcessRealm,
  paid: Ref.Ref<ReadonlyArray<string>>,
  { afterRequest = () => Effect.void, isDown = () => Effect.succeed(false) }: SeatTraffic = {},
) => {
  const minterAuth = `Basic ${Base64.encode(`${realm.minter.email}:${realm.minter.apiKey}`)}`
  return HttpClient.make((request, url) =>
    (request.headers['authorization'] === minterAuth
      ? Ref.update(
          paid,
          Arr.append(
            `${request.method} ${url.pathname.replace(/\/messages\/\d+$/, '/messages/{id}')}`,
          ),
        )
      : Effect.void
    ).pipe(
      Effect.andThen(isDown(webRequestOf(request, url))),
      Effect.flatMap((down) =>
        down
          ? Effect.succeed(HttpClientResponse.fromWeb(request, new Response('', { status: 503 })))
          : realm.client.execute(request),
      ),
      Effect.tap(() => afterRequest(realm, webRequestOf(request, url))),
    ),
  )
}

const isPosted = (body: string) => (event: InboundEvent) =>
  event.kind === 'message-posted' && event.message.body === body

const say = (speaker: ZulipAdapter, body: string) =>
  speaker.publisher.post(CHANNEL, decodeMessageBodySync(body)).pipe(Effect.orDie)

/** `seats` seats, started and listening to one channel, with their boot reads behind them. */
const startFleet = (
  seats: number,
  traffic: SeatTraffic = {},
): Effect.Effect<Fleet, never, Scope.Scope> =>
  Effect.gen(function* () {
    const realm = yield* makeInProcessRealm
    yield* realm.addChannel(CHANNEL)
    const paid = yield* Ref.make<ReadonlyArray<string>>([])
    const adapterOn = (client: HttpClient.HttpClient, name: string) =>
      zulipAdapter({
        realmUrl: realm.url,
        minterEmail: realm.minter.email,
        minterApiKey: Redacted.make(realm.minter.apiKey),
      }).pipe(
        Effect.provideService(HttpClient.HttpClient, client),
        Effect.tap((adapter) => adapter.identity.acquire(decodeBotNameSync(name))),
        Effect.orDie,
      )
    const speaker = (name: string) => adapterOn(realm.client, name)
    const unseen = yield* (yield* speaker('early-bird')).publisher
      .post(CHANNEL, decodeMessageBodySync('is anyone here yet?'), {
        thread: decodeThreadNameSync('arrivals'),
      })
      .pipe(Effect.orDie)
    const counted = countingMinter(realm, paid, traffic)
    const heard = yield* Effect.forEach(Arr.range(1, seats), (n) =>
      Effect.gen(function* () {
        const seat = yield* adapterOn(counted, `seat-${n}`)
        yield* seat.inbox.subscribe(CHANNEL).pipe(Effect.orDie)
        return yield* eventQueue(seat)
      }),
    )
    yield* say(yield* speaker('starter'), 'started')
    yield* Effect.forEach(heard, (seat) => awaitEvent(seat, 'started', isPosted('started')))
    yield* Ref.set(paid, [])
    return { realm, heard, unseen, speaker, paidByMinter: Ref.get(paid) }
  })

/** The event each seat heard that satisfies `predicate`. */
const everySeatHears = (
  fleet: Fleet,
  description: string,
  predicate: (event: InboundEvent) => boolean,
): Effect.Effect<ReadonlyArray<InboundEvent>> =>
  Effect.forEach(fleet.heard, (seat) => awaitEvent(seat, description, predicate))

const messagesOf = (events: ReadonlyArray<InboundEvent>) =>
  events.flatMap((e) => (e.kind === 'message-posted' ? [e.message] : []))

const forOneSeatAndForMany = (
  name: string,
  body: (fleet: Fleet) => Effect.Effect<void, never, Scope.Scope>,
): void => {
  for (const seats of [1, MANY]) {
    effectTest(`${name} (${seats} listening)`, () => startFleet(seats).pipe(Effect.flatMap(body)), {
      layer: QUIET_TEST_CLOCK,
    })
  }
}

forOneSeatAndForMany('hearing a message without a mention costs the minter nothing', (fleet) =>
  Effect.gen(function* () {
    const alice = yield* fleet.speaker('alice')
    yield* say(alice, 'plain words')
    yield* everySeatHears(fleet, 'the message', isPosted('plain words'))
    expect(yield* fleet.paidByMinter).toEqual([])
  }),
)

const describeMention = (mention: Mention): string =>
  mention._tag === 'UserMention'
    ? `${mention.identity.name} (${mention.identity.kind})`
    : mention._tag

forOneSeatAndForMany('hearing who a message mentions costs the minter nothing', (fleet) =>
  Effect.gen(function* () {
    const alice = yield* fleet.speaker('alice')
    const body = '@**seat-1** and @**all**, not @_**alice** nor `@**alice**`'
    yield* say(alice, body)
    const messages = messagesOf(yield* everySeatHears(fleet, 'the mention', isPosted(body)))
    expect(messages).toHaveLength(fleet.heard.length)
    for (const message of messages) {
      expect(message.mentions.map(describeMention)).toEqual([
        'seat-1 (agent)',
        'ChannelWildcardMention',
      ])
    }
    expect(yield* fleet.paidByMinter).toEqual([])
  }),
)

forOneSeatAndForMany(
  'naming users who joined after the seats started costs the minter nothing',
  (fleet) =>
    Effect.gen(function* () {
      yield* fleet.realm.addUser('Newcomer Human', 'human')
      const newcomer = yield* fleet.speaker('newcomer')
      const body = 'I am new, and so is @**Newcomer Human**'
      const posted = yield* say(newcomer, body)
      const messages = messagesOf(
        yield* everySeatHears(fleet, "the newcomer's post", isPosted(body)),
      )
      expect(messages).toHaveLength(fleet.heard.length)
      for (const { sender, mentions } of messages) {
        expect(sender).toMatchObject({ name: 'newcomer', kind: 'agent' })
        expect(mentions.map(describeMention)).toEqual(['Newcomer Human (human)'])
      }

      const reactor = yield* fleet.speaker('late-reactor')
      yield* reactor.publisher.react(posted, decodeEmojiSync('wave')).pipe(Effect.orDie)
      const reactions = yield* everySeatHears(
        fleet,
        "the newcomer's reaction",
        (e) => e.kind === 'reaction-added',
      )
      for (const reaction of reactions) {
        expect(reaction).toMatchObject({ by: { name: 'late-reactor', kind: 'agent' } })
      }
      expect(yield* fleet.paidByMinter).toEqual([])
    }),
)

forOneSeatAndForMany(
  'naming a user renamed after the seats started costs the minter nothing',
  (fleet) =>
    Effect.gen(function* () {
      const alice = yield* fleet.speaker('alice')
      const { id } = yield* alice.identity.currentIdentity()
      yield* fleet.realm.renameUser(Number(id), 'alice-the-second')
      yield* say(alice, 'new name, same me')
      const messages = messagesOf(
        yield* everySeatHears(fleet, 'the renamed post', isPosted('new name, same me')),
      )
      for (const { sender } of messages) {
        expect(sender).toMatchObject({ name: 'alice-the-second', kind: 'agent' })
      }
      expect(yield* fleet.paidByMinter).toEqual([])
    }),
)

forOneSeatAndForMany(
  'hearing a reaction to a message the seats have not seen costs the minter nothing',
  (fleet) =>
    Effect.gen(function* () {
      const alice = yield* fleet.speaker('alice')
      yield* alice.publisher.react(fleet.unseen, decodeEmojiSync('wave')).pipe(Effect.orDie)
      const reactions = yield* everySeatHears(
        fleet,
        'the reaction',
        (e) => e.kind === 'reaction-added',
      )
      expect(reactions).toHaveLength(fleet.heard.length)
      for (const reaction of reactions) {
        expect(reaction).toMatchObject({
          target: fleet.unseen,
          emoji: 'wave',
          by: { name: 'alice', kind: 'agent' },
        })
      }
      expect(yield* fleet.paidByMinter).toEqual([])
    }),
)

forOneSeatAndForMany('a heartbeat costs the minter nothing', (fleet) =>
  Effect.gen(function* () {
    yield* TestClock.adjust(Duration.minutes(5))
    expect(yield* fleet.paidByMinter).toEqual([])
  }),
)

const hearsMention = (fleet: Fleet, body: string) =>
  Effect.gen(function* () {
    const messages = messagesOf(yield* everySeatHears(fleet, 'the mention', isPosted(body)))
    expect(messages).toHaveLength(fleet.heard.length)
    for (const message of messages) {
      expect(message.mentions.map(describeMention)).toEqual(['seat-1 (agent)'])
    }
  })

/** Zulip's `DEFAULT_EVENT_QUEUE_TIMEOUT_SECS`, which a seat that asks for no timeout gets. */
const IDLE_TIMEOUT = Duration.minutes(10)

effectTest(
  'a seat that hears only heartbeats keeps both its queues past the idle timeout',
  () =>
    Effect.gen(function* () {
      const registrations = yield* Ref.make(0)
      yield* startFleet(1, {
        afterRequest: (_realm, request) =>
          isRequest(request, 'POST', '/register')
            ? Ref.update(registrations, (n) => n + 1)
            : Effect.void,
      })
      yield* Ref.set(registrations, 0)
      yield* TestClock.adjust(Duration.times(IDLE_TIMEOUT, 3))
      expect(yield* Ref.get(registrations)).toBe(0)
    }),
  { layer: QUIET_TEST_CLOCK },
)

effectTest(
  'a seat too busy to hear a heartbeat keeps both its queues past the idle timeout',
  () =>
    Effect.gen(function* () {
      const fleet = yield* startFleet(1)
      const alice = yield* fleet.speaker('alice')
      const gap = Duration.seconds(5)
      const posts = Math.ceil(Duration.toSeconds(IDLE_TIMEOUT) / Duration.toSeconds(gap)) + 5
      yield* Effect.forEach(Arr.range(1, posts), (n) =>
        Effect.gen(function* () {
          yield* say(alice, `${n} @**seat-1**`)
          yield* hearsMention(fleet, `${n} @**seat-1**`)
          yield* TestClock.adjust(gap)
        }),
      )
      expect(yield* fleet.paidByMinter).toEqual([])
    }),
  { layer: QUIET_TEST_CLOCK },
)

/** Posts `body` once, straight after the next queue a seat registers. */
const postAfterNextRegistration =
  (pending: Ref.Ref<Option.Option<string>>) =>
  (realm: InProcessRealm, request: Request): Effect.Effect<void> =>
    isRequest(request, 'POST', '/register')
      ? Ref.getAndSet(pending, Option.none()).pipe(
          Effect.flatMap(
            Option.match({
              onNone: () => Effect.void,
              onSome: (body) => realm.post(CHANNEL, body),
            }),
          ),
        )
      : Effect.void

effectTest(
  'a seat whose rendering queue expires still hears who is mentioned, and takes up a new one',
  () =>
    Effect.gen(function* () {
      const fleet = yield* startFleet(1)
      const alice = yield* fleet.speaker('alice')
      yield* say(alice, 'hello')
      yield* everySeatHears(fleet, 'hello', isPosted('hello'))

      yield* fleet.realm.expireQueues('rendered')
      yield* say(alice, 'first @**seat-1**')
      yield* hearsMention(fleet, 'first @**seat-1**')
      expect(yield* fleet.paidByMinter).toEqual(['GET /api/v1/messages/{id}'])

      yield* say(alice, 'second @**seat-1**')
      yield* hearsMention(fleet, 'second @**seat-1**')
      expect(yield* fleet.paidByMinter).toEqual(['GET /api/v1/messages/{id}'])
    }),
  { layer: QUIET_TEST_CLOCK },
)

effectTest(
  'a seat that cannot yet read a lost rendering takes up one new queue, however often it tries',
  () =>
    Effect.gen(function* () {
      const registrations = yield* Ref.make(0)
      const outages = yield* Ref.make(0)
      const fleet = yield* startFleet(1, {
        afterRequest: (_realm, request) =>
          isRequest(request, 'POST', '/register')
            ? Ref.update(registrations, (n) => n + 1)
            : Effect.void,
        isDown: (request) =>
          isSingleMessageRead(request)
            ? Ref.modify(outages, (left) => [left > 0, Math.max(0, left - 1)] as const)
            : Effect.succeed(false),
      })
      yield* Ref.set(registrations, 0)
      yield* Ref.set(outages, 6)

      yield* fleet.realm.expireQueues('rendered')
      yield* fleet.realm.post(CHANNEL, 'lost @**seat-1**')
      yield* TestClock.adjust(Duration.minutes(5))
      yield* hearsMention(fleet, 'lost @**seat-1**')
      expect(yield* Ref.get(outages)).toBe(0)
      expect(yield* Ref.get(registrations)).toBe(1)
    }),
  { layer: QUIET_TEST_CLOCK },
)

effectTest(
  'a seat that takes up a new raw queue learns what changed about users in between',
  () =>
    Effect.gen(function* () {
      const renaming = yield* Ref.make(Option.none<number>())
      const fleet = yield* startFleet(1, {
        afterRequest: (realm, request) =>
          isRequest(request, 'GET', '/events')
            ? Ref.getAndSet(renaming, Option.none()).pipe(
                Effect.flatMap(
                  Option.match({
                    onNone: () => Effect.void,
                    onSome: (userId) => realm.renameUser(userId, 'alice-the-second'),
                  }),
                ),
              )
            : Effect.void,
      })
      const alice = yield* fleet.speaker('alice')
      yield* say(alice, 'before')
      yield* everySeatHears(fleet, 'before', isPosted('before'))
      const { id } = yield* alice.identity.currentIdentity()

      yield* Ref.set(renaming, Option.some(Number(id)))
      yield* fleet.realm.expireQueues('raw')
      yield* TestClock.adjust(Duration.seconds(1))
      expect(yield* Ref.get(renaming)).toEqual(Option.none())
      yield* say(alice, 'after')
      const messages = messagesOf(yield* everySeatHears(fleet, 'after', isPosted('after')))
      expect(messages.map((m) => String(m.sender.name))).toEqual(['alice-the-second'])
    }),
  { layer: QUIET_TEST_CLOCK },
)

effectTest(
  'a seat whose raw queue expires takes up a new pair and replays what landed between them',
  () =>
    Effect.gen(function* () {
      const pending = yield* Ref.make(Option.none<string>())
      const fleet = yield* startFleet(1, { afterRequest: postAfterNextRegistration(pending) })
      const alice = yield* fleet.speaker('alice')
      yield* Ref.set(pending, Option.some('between queues @**seat-1**'))
      yield* fleet.realm.expireQueues('raw')
      yield* hearsMention(fleet, 'between queues @**seat-1**')

      yield* say(alice, 'settled')
      yield* everySeatHears(fleet, 'settled', isPosted('settled'))
      const paidToRecover = yield* fleet.paidByMinter
      yield* say(alice, 'after @**seat-1**')
      yield* hearsMention(fleet, 'after @**seat-1**')
      expect(yield* fleet.paidByMinter).toEqual(paidToRecover)
    }),
  { layer: QUIET_TEST_CLOCK },
)

effectTest(
  'a message that lands between the first two registrations does not unpair the messages after it',
  () =>
    Effect.gen(function* () {
      const pending = yield* Ref.make(Option.some('too early for @**seat-1**'))
      const fleet = yield* startFleet(1, { afterRequest: postAfterNextRegistration(pending) })
      expect(yield* Ref.get(pending)).toEqual(Option.none())
      const alice = yield* fleet.speaker('alice')
      yield* say(alice, 'in time for @**seat-1**')
      yield* hearsMention(fleet, 'in time for @**seat-1**')
      expect(yield* fleet.paidByMinter).toEqual([])
    }),
  { layer: QUIET_TEST_CLOCK },
)

effectTest(
  'a user who joins just after a seat reads the user list is still known to it',
  () =>
    Effect.gen(function* () {
      const joined = yield* Ref.make<ReadonlyArray<string>>([])
      const joinAfterEachRead = (realm: InProcessRealm, request: Request): Effect.Effect<void> =>
        isRequest(request, 'GET', '/users')
          ? Ref.modify(joined, (names) => {
              const name = `Joiner ${names.length + 1}`
              return [name, Arr.append(names, name)] as const
            }).pipe(Effect.flatMap((name) => realm.addUser(name, 'human')))
          : Effect.void
      const fleet = yield* startFleet(1, { afterRequest: joinAfterEachRead })
      const names = yield* Ref.get(joined)
      expect(names.length).toBeGreaterThan(0)

      const alice = yield* fleet.speaker('alice')
      const body = names.map((name) => `@**${name}**`).join(' ')
      yield* say(alice, body)
      const messages = messagesOf(yield* everySeatHears(fleet, 'the mentions', isPosted(body)))
      expect(messages.flatMap((m) => m.mentions.map(describeMention))).toEqual(
        names.map((name) => `${name} (human)`),
      )
      expect(yield* fleet.paidByMinter).toEqual([])
    }),
  { layer: QUIET_TEST_CLOCK },
)

const MOST_OF_THE_TIMEOUT = Duration.times(IDLE_TIMEOUT, 0.8)

effectTest(
  'a seat that restarts hears who was mentioned while it was down, from the queues it left behind',
  () =>
    Effect.gen(function* () {
      const realm = yield* makeInProcessRealm
      yield* realm.addChannel(CHANNEL)
      const paid = yield* Ref.make<ReadonlyArray<string>>([])
      const stored = yield* Ref.make(Option.none<EventQueueCursor>())
      const store = (cursor: EventQueueCursor) => Ref.set(stored, Option.some(cursor))
      const runSeat = Effect.gen(function* () {
        const seat = yield* zulipAdapter({
          realmUrl: realm.url,
          minterEmail: realm.minter.email,
          minterApiKey: Redacted.make(realm.minter.apiKey),
          onQueueRegister: store,
          onQueueAdvance: store,
          resumeQueue: () => Ref.get(stored),
        }).pipe(Effect.provideService(HttpClient.HttpClient, countingMinter(realm, paid)))
        yield* seat.identity.acquire(decodeBotNameSync('seat-1'))
        return seat
      })

      yield* Effect.scoped(
        Effect.gen(function* () {
          const seat = yield* runSeat
          yield* seat.inbox.subscribe(CHANNEL)
          const heard = yield* eventQueue(seat)
          yield* realm.post(CHANNEL, 'before @**seat-1**')
          yield* awaitEvent(heard, 'before', isPosted('before @**seat-1**'))
          yield* TestClock.adjust(MOST_OF_THE_TIMEOUT)
        }),
      )
      yield* realm.post(CHANNEL, 'meanwhile @**seat-1**')
      yield* TestClock.adjust(MOST_OF_THE_TIMEOUT)

      const heard = yield* eventQueue(yield* runSeat)
      const event = yield* awaitEvent(heard, 'the backlog', isPosted('meanwhile @**seat-1**'))
      expect(messagesOf([event]).flatMap((m) => m.mentions.map(describeMention))).toEqual([
        'seat-1 (agent)',
      ])
      expect((yield* Ref.get(paid)).filter((r) => r.startsWith('GET /api/v1/messages'))).toEqual([])
    }),
  { layer: QUIET_TEST_CLOCK },
)
