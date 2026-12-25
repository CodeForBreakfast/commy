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
  type SubscriptionTarget,
} from '@commy/core/ports'
import { awaitEvent, eventQueue } from '@commy/testing/contract/helpers'
import { effectTest } from '@commy/testing/effect-test'
import { webRequestOf } from '@commy/testing/stub-http-client'
import {
  Array as Arr,
  Clock,
  Deferred,
  Duration,
  Effect,
  Layer,
  Option,
  Queue,
  Redacted,
  Ref,
  type Scope,
} from 'effect'
import { Base64 } from 'effect/encoding'
import { HttpClient, type HttpClientRequest, HttpClientResponse } from 'effect/http'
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
  /** The answer the realm gives this request instead of serving it. */
  readonly refusal?: (request: Request, onMinter: boolean) => Effect.Effect<Option.Option<Response>>
}

const isRequest = (request: Request, method: string, path: string): boolean =>
  request.method === method && new URL(request.url).pathname === `/api/v1${path}`

const isSingleMessageRead = (request: Request): boolean =>
  request.method === 'GET' && /^\/api\/v1\/messages\/\d+$/.test(new URL(request.url).pathname)

/** The realm's client, noting each request sent with the minter's credential. */
const countingMinter = (
  realm: InProcessRealm,
  paid: Ref.Ref<ReadonlyArray<string>>,
  { afterRequest = () => Effect.void, refusal = () => Effect.succeedNone }: SeatTraffic = {},
) => {
  const minterAuth = `Basic ${Base64.encode(`${realm.minter.email}:${realm.minter.apiKey}`)}`
  const onMinter = (request: HttpClientRequest.HttpClientRequest) =>
    request.headers['authorization'] === minterAuth
  return HttpClient.make((request, url) =>
    (onMinter(request)
      ? Ref.update(
          paid,
          Arr.append(
            `${request.method} ${url.pathname.replace(/\/messages\/\d+$/, '/messages/{id}')}`,
          ),
        )
      : Effect.void
    ).pipe(
      Effect.andThen(refusal(webRequestOf(request, url), onMinter(request))),
      Effect.flatMap(
        Option.match({
          onNone: () => realm.client.execute(request),
          onSome: (response) => Effect.succeed(HttpClientResponse.fromWeb(request, response)),
        }),
      ),
      Effect.tap(() => afterRequest(realm, webRequestOf(request, url))),
    ),
  )
}

const isPosted = (body: string) => (event: InboundEvent) =>
  event.kind === 'message-posted' && event.message.body === body

const say = (speaker: ZulipAdapter, body: string) =>
  speaker.publisher.post(CHANNEL, decodeMessageBodySync(body)).pipe(Effect.orDie)

const sayInTopic = (speaker: ZulipAdapter, topic: string, body: string) =>
  speaker.publisher
    .post(CHANNEL, decodeMessageBodySync(body), { thread: decodeThreadNameSync(topic) })
    .pipe(Effect.orDie, Effect.asVoid)

/** `seats` seats, started and following `follows`, with their boot reads behind them. */
const startFleet = (
  seats: number,
  traffic: SeatTraffic = {},
  follows: SubscriptionTarget = CHANNEL,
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
        yield* seat.inbox.subscribe(follows).pipe(Effect.orDie)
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

type RealmAction = (realm: InProcessRealm) => Effect.Effect<void>

/** Runs the pending action once, straight after the next queue a seat registers. */
const runAfterNextRegistration =
  (pending: Ref.Ref<Option.Option<RealmAction>>) =>
  (realm: InProcessRealm, request: Request): Effect.Effect<void> =>
    isRequest(request, 'POST', '/register')
      ? Ref.getAndSet(pending, Option.none()).pipe(
          Effect.flatMap(
            Option.match({
              onNone: () => Effect.void,
              onSome: (act) => act(realm),
            }),
          ),
        )
      : Effect.void

const post =
  (body: string): RealmAction =>
  (realm) =>
    realm.post(CHANNEL, body)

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
        refusal: (request) =>
          isSingleMessageRead(request)
            ? Ref.modify(outages, (left) => [left > 0, Math.max(0, left - 1)] as const).pipe(
                Effect.map((down) =>
                  down ? Option.some(new Response('', { status: 503 })) : Option.none(),
                ),
              )
            : Effect.succeedNone,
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
      const pending = yield* Ref.make(Option.none<RealmAction>())
      const fleet = yield* startFleet(1, { afterRequest: runAfterNextRegistration(pending) })
      const alice = yield* fleet.speaker('alice')
      yield* Ref.set(pending, Option.some(post('between queues @**seat-1**')))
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

const refusing = (status: number, code: string) => (): Response =>
  Response.json({ result: 'error', msg: 'refused', code }, { status })
const rateLimited = refusing(429, 'RATE_LIMIT_HIT')
const credentialRejected = refusing(401, 'UNAUTHORIZED')

const serverFailed = refusing(500, 'INTERNAL_SERVER_ERROR')

interface Refused {
  readonly at: number
  readonly path: string
}

interface RefusedSeat {
  readonly realm: InProcessRealm
  readonly sayIn: (topic: string, body: string) => Effect.Effect<void>
  readonly speaker: Fleet['speaker']
  /** Expires the seat's raw queue and has `missed` happen before it has another. */
  readonly loseQueue: (missed: Effect.Effect<void>) => Effect.Effect<void>
  readonly serveMinter: Effect.Effect<void>
  /** The requests on the minter the realm has refused. */
  readonly refused: Effect.Effect<ReadonlyArray<Refused>>
  /** The history reads on the minter the realm has served. */
  readonly historyServed: Effect.Effect<ReadonlyArray<string>>
  /** What the seat has heard since this was last asked. */
  readonly newlyHeard: Effect.Effect<ReadonlyArray<InboundEvent>>
}

interface Refusing {
  readonly follows?: SubscriptionTarget
  /** Which of the minter's requests the realm refuses. */
  readonly refuses?: (request: Request) => boolean
}

/** One listening seat, in a realm that refuses the minter until told to serve it. */
const seatRefusedOnMinter = (
  refuse: () => Response,
  { follows = CHANNEL, refuses = () => true }: Refusing = {},
): Effect.Effect<RefusedSeat, never, Scope.Scope> =>
  Effect.gen(function* () {
    const refusing = yield* Ref.make(false)
    const refused = yield* Ref.make<ReadonlyArray<Refused>>([])
    const historyServed = yield* Ref.make<ReadonlyArray<string>>([])
    const pending = yield* Ref.make(Option.none<RealmAction>())
    const { realm, heard, speaker } = yield* startFleet(
      1,
      {
        afterRequest: runAfterNextRegistration(pending),
        refusal: (request, onMinter) =>
          Effect.gen(function* () {
            if (!onMinter) return Option.none()
            if (refuses(request) && (yield* Ref.get(refusing))) {
              const at = yield* Clock.currentTimeMillis
              const path = new URL(request.url).pathname
              yield* Ref.update(refused, Arr.append({ at, path }))
              return Option.some(refuse())
            }
            if (isRequest(request, 'GET', '/messages')) {
              yield* Ref.update(historyServed, Arr.append(request.url))
            }
            return Option.none()
          }),
      },
      follows,
    )
    const alice = yield* speaker('alice')
    yield* Ref.set(historyServed, [])
    yield* Ref.set(refusing, true)
    return {
      realm,
      sayIn: (topic, body) => sayInTopic(alice, topic, body),
      speaker,
      loseQueue: (missed) =>
        Ref.set(
          pending,
          Option.some(() => missed),
        ).pipe(Effect.andThen(realm.expireQueues('raw'))),
      serveMinter: Ref.set(refusing, false),
      refused: Ref.get(refused),
      historyServed: Ref.get(historyServed),
      newlyHeard: Effect.forEach(heard, (seat) => Queue.clear(seat)).pipe(Effect.map(Arr.flatten)),
    }
  })

const bodiesOf = (events: ReadonlyArray<InboundEvent>) =>
  messagesOf(events).map((m) => String(m.body))

const mentioningBodiesOf = (events: ReadonlyArray<InboundEvent>) =>
  events.flatMap((e) => (e.kind === 'mention-received' ? [String(e.message.body)] : []))

/** Well inside the first try, which waits out a rate limit for a minute before it fails. */
const SOON_AFTER_THE_LOSS = Duration.seconds(10)
const FIRST_TRY_FAILED = Duration.seconds(90)
const LONG_ENOUGH_TO_CATCH_UP = Duration.minutes(30)

/** Longer than the client ever leaves between two requests of one rate-limited call. */
const LONGEST_WAIT_WITHIN_A_TRY = Duration.seconds(30)

effectTest(
  'a seat whose first catch-up fails, in a channel the shared account is not in, hears live messages meanwhile, then each missed message once',
  () =>
    Effect.gen(function* () {
      const seat = yield* seatRefusedOnMinter(rateLimited)
      yield* seat.loseQueue(
        Effect.all(
          [
            seat.sayIn('builds', 'one'),
            seat.sayIn('builds', 'two @**seat-1**'),
            seat.sayIn('reviews', 'three'),
            seat.sayIn('reviews', 'four @**seat-1**'),
          ],
          { discard: true },
        ),
      )
      yield* TestClock.adjust(SOON_AFTER_THE_LOSS)
      yield* seat.sayIn('builds', 'live @**seat-1**')
      yield* TestClock.adjust(Duration.seconds(1))
      const live = yield* seat.newlyHeard
      expect(bodiesOf(live)).toEqual(['live @**seat-1**'])
      expect(mentioningBodiesOf(live)).toEqual(['live @**seat-1**'])

      yield* TestClock.adjust(FIRST_TRY_FAILED)
      expect(yield* seat.newlyHeard).toEqual([])
      const now = yield* Clock.currentTimeMillis
      const quietFor = Arr.last(yield* seat.refused).pipe(
        Option.map(({ at }) => Duration.millis(now - at)),
      )
      expect(Option.exists(quietFor, Duration.isGreaterThan(LONGEST_WAIT_WITHIN_A_TRY))).toBe(true)

      yield* seat.serveMinter
      yield* TestClock.adjust(LONG_ENOUGH_TO_CATCH_UP)
      const caughtUp = yield* seat.newlyHeard
      expect(bodiesOf(caughtUp)).toEqual(
        expect.arrayContaining(['one', 'two @**seat-1**', 'three', 'four @**seat-1**']),
      )
      expect(Arr.dedupe(bodiesOf(caughtUp))).toEqual(bodiesOf(caughtUp))
      expect(bodiesOf(caughtUp)).not.toContain('live @**seat-1**')
      expect(mentioningBodiesOf(caughtUp)).toEqual(['two @**seat-1**', 'four @**seat-1**'])
    }),
  { layer: QUIET_TEST_CLOCK },
)

effectTest(
  'a seat refused its catch-up over and over leaves the minter alone between tries',
  () =>
    Effect.gen(function* () {
      const seat = yield* seatRefusedOnMinter(rateLimited)
      yield* seat.loseQueue(seat.sayIn('builds', 'missed'))
      yield* TestClock.adjust(Duration.hours(1))
      const refusedAt = (yield* seat.refused).map(({ at }) => at)
      const waits = Arr.zipWith(Arr.drop(refusedAt, 1), refusedAt, (later, earlier) =>
        Duration.millis(later - earlier),
      ).filter(Duration.isGreaterThan(LONGEST_WAIT_WITHIN_A_TRY))
      expect(waits.length).toBeGreaterThanOrEqual(5)
      expect(waits.length).toBeLessThanOrEqual(9)
    }),
  { layer: QUIET_TEST_CLOCK },
)

for (const [when, sinceTheFirst] of [
  ['during its first try', SOON_AFTER_THE_LOSS],
  ['between tries', FIRST_TRY_FAILED],
] as const) {
  effectTest(
    `a seat that loses a second queue ${when} hears once what each loss cost it`,
    () =>
      Effect.gen(function* () {
        const seat = yield* seatRefusedOnMinter(rateLimited)
        yield* seat.loseQueue(seat.sayIn('builds', 'first loss'))
        yield* TestClock.adjust(sinceTheFirst)
        yield* seat.sayIn('builds', 'heard in between')
        yield* TestClock.adjust(Duration.seconds(1))
        yield* seat.loseQueue(seat.sayIn('reviews', 'second loss'))
        yield* TestClock.adjust(FIRST_TRY_FAILED)
        expect(bodiesOf(yield* seat.newlyHeard)).toEqual(['heard in between'])

        yield* seat.serveMinter
        yield* TestClock.adjust(LONG_ENOUGH_TO_CATCH_UP)
        const caughtUp = bodiesOf(yield* seat.newlyHeard)
        expect(caughtUp.filter((body) => body.endsWith('loss'))).toEqual([
          'first loss',
          'second loss',
        ])
        expect(caughtUp).not.toContain('heard in between')
        const reads = yield* seat.historyServed
        expect(reads).not.toHaveLength(0)
        expect(reads).toEqual(Arr.dedupe(reads))
      }),
    { layer: QUIET_TEST_CLOCK },
  )
}

effectTest(
  'a seat whose catch-up meets a server error tries again and hears what it missed',
  () =>
    Effect.gen(function* () {
      const seat = yield* seatRefusedOnMinter(serverFailed)
      yield* seat.loseQueue(seat.sayIn('builds', 'missed'))
      yield* TestClock.adjust(SOON_AFTER_THE_LOSS)
      yield* seat.serveMinter
      yield* TestClock.adjust(LONG_ENOUGH_TO_CATCH_UP)
      expect(bodiesOf(yield* seat.newlyHeard)).toContain('missed')
    }),
  { layer: QUIET_TEST_CLOCK },
)

for (const [search, isPrivateSearch] of [
  ['public', false],
  ['private', true],
] as const) {
  effectTest(
    `a seat refused only the search of ${search} channels still hears each missed message once`,
    () =>
      Effect.gen(function* () {
        const seat = yield* seatRefusedOnMinter(rateLimited, {
          refuses: (request) =>
            isRequest(request, 'GET', '/messages') &&
            new URL(request.url).searchParams.get('narrow')?.includes('negated') ===
              isPrivateSearch,
        })
        yield* seat.loseQueue(seat.sayIn('builds', 'missed'))
        yield* TestClock.adjust(FIRST_TRY_FAILED)
        expect(yield* seat.refused).not.toHaveLength(0)
        expect(bodiesOf(yield* seat.newlyHeard)).not.toContain('missed')
        yield* seat.serveMinter
        yield* TestClock.adjust(LONG_ENOUGH_TO_CATCH_UP)
        const caughtUp = bodiesOf(yield* seat.newlyHeard)
        expect(caughtUp.filter((body) => body === 'missed')).toHaveLength(1)
      }),
    { layer: QUIET_TEST_CLOCK },
  )
}

effectTest(
  'a seat that stops listening before it has caught up stops asking',
  () =>
    Effect.gen(function* () {
      const seat = yield* Effect.scoped(
        Effect.gen(function* () {
          const listening = yield* seatRefusedOnMinter(rateLimited)
          yield* listening.loseQueue(listening.sayIn('builds', 'missed'))
          yield* TestClock.adjust(FIRST_TRY_FAILED)
          return listening
        }),
      )
      const whileListening = yield* seat.refused
      expect(whileListening).not.toHaveLength(0)
      yield* TestClock.adjust(Duration.hours(1))
      expect(yield* seat.refused).toEqual(whileListening)
    }),
  { layer: QUIET_TEST_CLOCK },
)

effectTest(
  'a seat knows who joined while it had no queue once it has caught up',
  () =>
    Effect.gen(function* () {
      const seat = yield* seatRefusedOnMinter(rateLimited)
      const joined = yield* Deferred.make<ZulipAdapter>()
      yield* seat.loseQueue(
        seat.speaker('newcomer').pipe(
          Effect.flatMap((newcomer) => Deferred.succeed(joined, newcomer)),
          Effect.asVoid,
        ),
      )
      yield* TestClock.adjust(SOON_AFTER_THE_LOSS)
      const newcomer = yield* Deferred.await(joined)
      yield* seat.serveMinter
      yield* TestClock.adjust(LONG_ENOUGH_TO_CATCH_UP)
      yield* seat.newlyHeard
      yield* sayInTopic(newcomer, 'builds', 'hello')
      yield* TestClock.adjust(Duration.seconds(1))
      expect(messagesOf(yield* seat.newlyHeard).map((m) => m.sender.kind)).toEqual(['agent'])
    }),
  { layer: QUIET_TEST_CLOCK },
)

const mentionedIn = (events: ReadonlyArray<InboundEvent>) =>
  messagesOf(events).flatMap((m) => m.mentions.map(describeMention))

effectTest(
  'a seat that hears of one user on an old list still learns who else changed while it had no queue',
  () =>
    Effect.gen(function* () {
      const seat = yield* seatRefusedOnMinter(rateLimited)
      const bob = yield* seat.realm.addUser('Bob', 'human')
      const carol = yield* seat.realm.addUser('Carol', 'human')
      yield* seat.sayIn('builds', 'hello')
      yield* TestClock.adjust(Duration.seconds(1))
      yield* seat.loseQueue(seat.realm.renameUser(bob, 'Robert'))
      yield* TestClock.adjust(SOON_AFTER_THE_LOSS)
      yield* seat.realm.renameUser(carol, 'Caroline')
      yield* TestClock.adjust(Duration.seconds(1))
      yield* seat.serveMinter
      yield* TestClock.adjust(LONG_ENOUGH_TO_CATCH_UP)
      yield* seat.newlyHeard
      yield* seat.sayIn('builds', '@**Robert** @**Caroline**')
      yield* TestClock.adjust(Duration.seconds(1))
      expect(mentionedIn(yield* seat.newlyHeard)).toEqual(['Robert (human)', 'Caroline (human)'])
    }),
  { layer: QUIET_TEST_CLOCK },
)

const SLOW_READ = Duration.minutes(1)

/** One listening seat that knows Bob and Carol, in a realm that can be slow to send its user list. */
const seatSlowToReadUsers = Effect.gen(function* () {
  const slow = yield* Ref.make(false)
  const underWay = yield* Ref.make(0)
  const slowly = Ref.update(underWay, (n) => n + 1).pipe(
    Effect.andThen(Effect.sleep(SLOW_READ)),
    Effect.ensuring(Ref.update(underWay, (n) => n - 1)),
  )
  const pending = yield* Ref.make(Option.none<RealmAction>())
  const fleet = yield* startFleet(1, {
    afterRequest: (realm, request) =>
      runAfterNextRegistration(pending)(realm, request).pipe(
        Effect.andThen(Ref.get(slow)),
        Effect.flatMap((isSlow) =>
          isSlow && isRequest(request, 'GET', '/users') ? slowly : Effect.void,
        ),
      ),
  })
  const { realm, heard, paidByMinter } = fleet
  const mentionedAfter = (wait: Duration.Duration, body: string) =>
    realm.post(CHANNEL, body).pipe(
      Effect.andThen(TestClock.adjust(wait)),
      Effect.andThen(Effect.forEach(heard, (seat) => Queue.clear(seat))),
      Effect.map((events) => mentionedIn(events.flat())),
    )
  const bob = yield* realm.addUser('Bob', 'human')
  const carol = yield* realm.addUser('Carol', 'human')
  yield* mentionedAfter(Duration.seconds(1), 'hello')
  return {
    realm,
    bob,
    carol,
    mentionedAfter,
    /** Who a message mentions, as the seat hears it without any time passing. */
    mentionedAtOnce: (body: string) =>
      realm
        .post(CHANNEL, body)
        .pipe(Effect.andThen(everySeatHears(fleet, body, isPosted(body))), Effect.map(mentionedIn)),
    slowDown: Ref.set(slow, true),
    speedUp: Ref.set(slow, false),
    /** The slow reads of the user list the seat has yet to hear back from. */
    readsUnderWay: Ref.get(underWay),
    /** Expires the seat's raw queue and renames a user before it has another. */
    loseQueueWhileRenaming: (userId: number, name: string) =>
      Ref.set(
        pending,
        Option.some((inRealm: InProcessRealm) =>
          inRealm.renameUser(userId, name).pipe(Effect.andThen(inRealm.post(CHANNEL, 'missed'))),
        ),
      ).pipe(Effect.andThen(realm.expireQueues('raw'))),
    caughtUp: everySeatHears(fleet, 'missed', isPosted('missed')),
    userReads: paidByMinter.pipe(
      Effect.map((paid) => paid.filter((request) => request === 'GET /api/v1/users').length),
    ),
  }
})

effectTest(
  'a seat whose user list is slow to arrive reads it once, and hears live messages meanwhile',
  () =>
    Effect.gen(function* () {
      const seat = yield* seatSlowToReadUsers
      yield* seat.loseQueueWhileRenaming(seat.bob, 'Robert')
      yield* seat.caughtUp
      yield* seat.slowDown
      const readsToCatchUp = yield* seat.userReads

      expect(yield* seat.mentionedAfter(SOON_AFTER_THE_LOSS, '@**Robert**')).toEqual([
        'Bob (human)',
      ])
      yield* seat.realm.renameUser(seat.carol, 'Caro')
      yield* seat.realm.renameUser(seat.carol, 'Caroline')
      expect(yield* seat.mentionedAfter(Duration.seconds(1), '@**Caroline**')).toEqual([
        'Caroline (human)',
      ])
      yield* TestClock.adjust(SLOW_READ)
      yield* Effect.forEach(Arr.range(1, 20), () =>
        Effect.gen(function* () {
          expect(
            yield* seat.mentionedAfter(Duration.seconds(30), '@**Robert** @**Caroline**'),
          ).toEqual(['Robert (human)', 'Caroline (human)'])
        }),
      )
      expect((yield* seat.userReads) - readsToCatchUp).toBe(1)
    }),
  { layer: QUIET_TEST_CLOCK },
)

effectTest(
  'a seat that loses a second queue while it reads the user list learns who changed in both gaps',
  () =>
    Effect.gen(function* () {
      const seat = yield* seatSlowToReadUsers
      yield* seat.loseQueueWhileRenaming(seat.bob, 'Robert')
      yield* seat.caughtUp
      yield* seat.slowDown
      yield* seat.mentionedAfter(SOON_AFTER_THE_LOSS, 'starts the read')
      yield* seat.loseQueueWhileRenaming(seat.carol, 'Caroline')
      yield* TestClock.adjust(LONG_ENOUGH_TO_CATCH_UP)
      yield* seat.mentionedAfter(Duration.times(SLOW_READ, 2), 'reads it again')
      expect(yield* seat.mentionedAfter(Duration.seconds(1), '@**Robert** @**Caroline**')).toEqual([
        'Robert (human)',
        'Caroline (human)',
      ])
    }),
  { layer: QUIET_TEST_CLOCK },
)

effectTest(
  'a seat whose user list arrives promptly goes by it from the first live message after a loss',
  () =>
    Effect.gen(function* () {
      const seat = yield* seatSlowToReadUsers
      yield* seat.loseQueueWhileRenaming(seat.bob, 'Robert')
      yield* seat.caughtUp
      expect(yield* seat.mentionedAtOnce('@**Robert**')).toEqual(['Robert (human)'])
    }),
  { layer: QUIET_TEST_CLOCK },
)

effectTest(
  'a seat that loses a second queue while it reads the user list goes by a new read alone',
  () =>
    Effect.gen(function* () {
      const seat = yield* seatSlowToReadUsers
      yield* seat.loseQueueWhileRenaming(seat.bob, 'Robert')
      yield* seat.caughtUp
      yield* seat.slowDown
      yield* seat.mentionedAfter(SOON_AFTER_THE_LOSS, 'starts the read')
      expect(yield* seat.readsUnderWay).toBe(1)
      yield* seat.realm.renameUser(seat.carol, 'Caro')
      expect(yield* seat.mentionedAtOnce('@**Caro**')).toEqual(['Caro (human)'])
      yield* seat.speedUp
      yield* seat.loseQueueWhileRenaming(seat.carol, 'Caroline')
      yield* seat.caughtUp
      expect(yield* seat.mentionedAtOnce('@**Robert** @**Caroline**')).toEqual([
        'Robert (human)',
        'Caroline (human)',
      ])
      expect(yield* seat.readsUnderWay).toBe(0)
    }),
  { layer: QUIET_TEST_CLOCK },
)

effectTest(
  'a seat that stops listening while it reads the user list gives up the read',
  () =>
    Effect.gen(function* () {
      const seat = yield* Effect.scoped(
        Effect.gen(function* () {
          const listening = yield* seatSlowToReadUsers
          yield* listening.loseQueueWhileRenaming(listening.bob, 'Robert')
          yield* listening.caughtUp
          yield* listening.slowDown
          yield* listening.mentionedAfter(SOON_AFTER_THE_LOSS, 'starts the read')
          expect(yield* listening.readsUnderWay).toBe(1)
          return listening
        }),
      )
      expect(yield* seat.readsUnderWay).toBe(0)
    }),
  { layer: QUIET_TEST_CLOCK },
)

effectTest(
  'a seat refused the user list asks again, and keeps who joined meanwhile if the list lacks them',
  () =>
    Effect.gen(function* () {
      const listed = yield* Ref.make<ReadonlyArray<object>>([])
      const listing = yield* Ref.make<'served' | 'refused' | 'slowly refused' | 'stale'>('served')
      const readUnderWay = yield* Ref.make(false)
      const pending = yield* Ref.make(Option.none<RealmAction>())
      const { realm, heard } = yield* startFleet(1, {
        afterRequest: runAfterNextRegistration(pending),
        refusal: (request) =>
          Effect.gen(function* () {
            if (!isRequest(request, 'GET', '/users')) return Option.none()
            const as = yield* Ref.get(listing)
            if (as === 'served') return Option.none()
            if (as === 'refused') return Option.some(credentialRejected())
            if (as === 'slowly refused') {
              yield* Ref.set(readUnderWay, true)
              yield* Effect.sleep(SLOW_READ)
              yield* Ref.set(readUnderWay, false)
              return Option.some(credentialRejected())
            }
            return Option.some(
              Response.json({ result: 'success', msg: '', members: yield* Ref.get(listed) }),
            )
          }),
      })
      const mentionedAfter = (wait: Duration.Duration, body: string) =>
        realm.post(CHANNEL, body).pipe(
          Effect.andThen(TestClock.adjust(wait)),
          Effect.andThen(Effect.forEach(heard, (seat) => Queue.clear(seat))),
          Effect.map((events) => mentionedIn(events.flat())),
        )
      const bob = yield* realm.addUser('Bob', 'human')
      yield* mentionedAfter(Duration.seconds(1), 'hello')
      yield* Ref.set(listed, [
        {
          user_id: bob,
          email: 'bob@example.com',
          full_name: 'Robert',
          is_bot: false,
          is_active: true,
        },
      ])
      yield* Ref.set(listing, 'refused')
      yield* Ref.set(
        pending,
        Option.some((inRealm: InProcessRealm) => inRealm.renameUser(bob, 'Robert')),
      )
      yield* realm.expireQueues('raw')
      yield* TestClock.adjust(LONG_ENOUGH_TO_CATCH_UP)
      expect(yield* mentionedAfter(Duration.seconds(1), '@**Robert**')).toEqual(['Bob (human)'])
      yield* realm.addUser('Dana', 'human')
      yield* Ref.set(listing, 'slowly refused')
      yield* TestClock.adjust(Duration.minutes(1))
      yield* mentionedAfter(SOON_AFTER_THE_LOSS, 'asks again')
      expect(yield* Ref.get(readUnderWay)).toBe(true)
      yield* realm.addUser('Erin', 'human')
      yield* TestClock.adjust(Duration.seconds(1))
      expect(yield* Ref.get(readUnderWay)).toBe(true)
      yield* TestClock.adjust(SLOW_READ)
      expect(yield* Ref.get(readUnderWay)).toBe(false)

      yield* Ref.set(listing, 'stale')
      yield* mentionedAfter(Duration.minutes(3), 'asks once more')
      expect(yield* mentionedAfter(Duration.seconds(1), '@**Robert** @**Dana** @**Erin**')).toEqual(
        ['Robert (human)', 'Dana (human)', 'Erin (human)'],
      )
    }),
  { layer: QUIET_TEST_CLOCK },
)

effectTest(
  'a seat following new topics hears a missed opener after it has heard a live reply',
  () =>
    Effect.gen(function* () {
      const seat = yield* seatRefusedOnMinter(rateLimited, {
        follows: { kind: 'new-topics-in-channel', channel: CHANNEL },
      })
      yield* seat.loseQueue(seat.sayIn('builds', 'opener'))
      yield* TestClock.adjust(SOON_AFTER_THE_LOSS)
      yield* seat.sayIn('builds', 'live reply')
      yield* TestClock.adjust(Duration.seconds(1))
      yield* seat.serveMinter
      yield* TestClock.adjust(LONG_ENOUGH_TO_CATCH_UP)
      yield* seat.sayIn('builds', 'later reply')
      yield* TestClock.adjust(Duration.seconds(1))
      const inBuilds = messagesOf(yield* seat.newlyHeard).filter((m) =>
        Option.exists(m.ref.thread, (thread) => thread.name === 'builds'),
      )
      expect(inBuilds.map((m) => String(m.body))).toEqual(['live reply', 'opener'])
    }),
  { layer: QUIET_TEST_CLOCK },
)

effectTest(
  'a seat whose catch-up the realm will never serve tries once and goes on hearing live messages',
  () =>
    Effect.gen(function* () {
      const seat = yield* seatRefusedOnMinter(credentialRejected)
      yield* seat.loseQueue(seat.sayIn('builds', 'missed'))
      yield* TestClock.adjust(LONG_ENOUGH_TO_CATCH_UP)
      yield* seat.sayIn('builds', 'live')
      yield* TestClock.adjust(Duration.seconds(1))
      expect(bodiesOf(yield* seat.newlyHeard)).toEqual(['live'])
      const refusedOn = (path: string, refused: ReadonlyArray<Refused>) =>
        refused.filter((r) => r.path.endsWith(path))
      const refused = yield* seat.refused
      expect(Arr.dedupe(refusedOn('/messages', refused).map(({ at }) => at))).toHaveLength(1)
      expect(refusedOn('/users', refused).length).toBeLessThanOrEqual(
        Duration.toMinutes(LONG_ENOUGH_TO_CATCH_UP) + 1,
      )
    }),
  { layer: QUIET_TEST_CLOCK },
)

effectTest(
  'a message that lands between the first two registrations does not unpair the messages after it',
  () =>
    Effect.gen(function* () {
      const pending = yield* Ref.make(Option.some(post('too early for @**seat-1**')))
      const fleet = yield* startFleet(1, { afterRequest: runAfterNextRegistration(pending) })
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
