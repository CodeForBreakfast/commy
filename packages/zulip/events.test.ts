import { expect, test } from 'bun:test'
import { captureLogger } from '@commy/core/logging'
import type {
  EventQueueCursor,
  Identity,
  InboundEvent,
  MessageRef,
  RealmSettings,
} from '@commy/core/ports'
import {
  ChannelPermalinkSchema,
  decodeChannelIdSync,
  decodeChannelNameSync,
  decodeDisplayNameSync,
  decodeIdentityIdSync,
  decodeMessageBodySync,
  decodeMessageIdSync,
  decodeThreadNameSync,
  decodeTimestampSync,
  InboxError,
  MessagePermalinkSchema,
  mentionedIdentities,
  ThreadPermalinkSchema,
} from '@commy/core/ports'
import { replayDelays } from '@commy/testing/schedule-replay'
import { Array as Arr, Duration, Effect, Fiber, Layer, Option, Ref, Schema, Stream } from 'effect'
import { TestClock } from 'effect/testing'
import { registerQueue } from './event-queue.ts'
import type { DirectoryLookup, EventsConfig, ParsedZulipMessage } from './events.ts'
import {
  catchUpRetrySchedule,
  createMessageRefCache,
  defaultRetrySchedule,
  inboxEvents,
  mapMessageEvent,
  messageToInboundEvents,
  RESUME_VERDICT_FALLBACK,
  reactionToInboundEvent,
} from './events.ts'
import type { ZulipHttp } from './http.ts'
import { ZulipApiError } from './http.ts'
import type { RenderedContentLookup } from './rendered-content.ts'

const PERMALINK_BASE = 'https://zulip.example.com'

const HERMES: Identity = {
  id: decodeIdentityIdSync('9'),
  name: decodeDisplayNameSync('hermes-agent'),
  kind: 'agent',
}

const MAINTAINER: Identity = {
  id: decodeIdentityIdSync('5'),
  name: decodeDisplayNameSync('Robin Reyes'),
  kind: 'human',
}

const directoryFor = (...identities: ReadonlyArray<Identity>): DirectoryLookup => {
  const directory: DirectoryLookup = {
    byId: new Map(identities.map((i) => [Number(i.id), i])),
    cover: () => Effect.succeed(directory),
  }
  return directory
}

const messageMentioning = (target: Identity, sender: Identity): ParsedZulipMessage => ({
  id: 100,
  sender_id: Number(sender.id),
  sender_full_name: sender.name,
  stream_id: 1,
  display_recipient: 'general',
  subject: 'topic',
  content: `oi @**${target.name}** wake up`,
  timestamp: 1_700_000_000,
})

// Mentions now come from Zulip's own render, so a test that expects one has
// to say what Zulip rendered. `rendering` is the whole substrate answer these
// tests stand in for; `NO_RENDER` is a message Zulip declined to render a
// mention span for.
const rendering = (target: Identity): RenderedContentLookup => {
  const html = `<p>oi <span class="user-mention" data-user-id="${target.id}">@${target.name}</span> wake up</p>`
  return () => Effect.succeedSome(html)
}

const NO_RENDER: RenderedContentLookup = () => Effect.succeedNone

test('fires mention-received when bound identity is in content even if flags lack "mentioned"', () => {
  // The minter-routing gap: on the real realm, the events
  // queue is registered against the minter, so `flags.mentioned` is keyed
  // to the queue owner — false for cross-bot mentions. Synthesis must gate
  // on the bound identity appearing in `portMessage.mentions`, not on the
  // queue-owner's flag.
  const directory = directoryFor(HERMES, MAINTAINER)
  const message = messageMentioning(HERMES, MAINTAINER)

  const events = Effect.runSync(
    messageToInboundEvents(message, directory, HERMES, PERMALINK_BASE, rendering(HERMES)),
  )
  const mention = events.find((e) => e.kind === 'mention-received')

  expect(mention).toBeDefined()
  if (mention !== undefined && mention.kind === 'mention-received') {
    expect(mentionedIdentities(mention.mentions).map((m) => m.id)).toContain(HERMES.id)
  }
})

test('decorates the inbound message ref with message, channel and topic permalinks', () => {
  const directory = directoryFor(HERMES, MAINTAINER)
  const message = messageMentioning(HERMES, MAINTAINER)

  const events = Effect.runSync(
    messageToInboundEvents(
      message,
      directory,
      HERMES,
      'https://zulip.example.com',
      rendering(HERMES),
    ),
  )
  const posted = events.find((e) => e.kind === 'message-posted')

  expect(posted).toBeDefined()
  if (posted !== undefined && posted.kind === 'message-posted') {
    const ref = posted.message.ref
    expect(ref.permalink).toBe(
      MessagePermalinkSchema.make(
        'https://zulip.example.com/#narrow/channel/1-general/topic/topic/near/100',
      ),
    )
    expect(ref.channel.permalink).toBe(
      ChannelPermalinkSchema.make('https://zulip.example.com/#narrow/channel/1-general'),
    )
    expect(Option.map(ref.thread, (t) => t.permalink)).toEqual(
      Option.some(
        ThreadPermalinkSchema.make(
          'https://zulip.example.com/#narrow/channel/1-general/topic/topic/with/100',
        ),
      ),
    )
  }
})

// A seat minted after the user list was cached is missing from it. The realm
// still knows it, so `cover` finds it; a sender nobody can find is not a person.
const NEW_BOT: Identity = {
  id: decodeIdentityIdSync('77'),
  name: decodeDisplayNameSync('cc-example-0a1b2c3d'),
  kind: 'agent',
}

const directoryMissing = (found: ReadonlyArray<Identity>): DirectoryLookup => {
  const known = directoryFor(HERMES, MAINTAINER)
  return { ...known, cover: () => Effect.succeed(directoryFor(HERMES, MAINTAINER, ...found)) }
}

const senderOf = (newcomer: Identity, directory: DirectoryLookup): Identity => {
  const events = Effect.runSync(
    messageToInboundEvents(
      messageMentioning(HERMES, newcomer),
      directory,
      HERMES,
      PERMALINK_BASE,
      rendering(HERMES),
    ),
  )
  const posted = events.find((e) => e.kind === 'message-posted')
  if (posted?.kind !== 'message-posted') throw new Error('no message-posted event')
  return posted.message.sender
}

test('a bot minted after the user list was cached reads as an agent', () => {
  expect(senderOf(NEW_BOT, directoryMissing([NEW_BOT])).kind).toBe('agent')
})

test('a sender the realm cannot place reads as unknown, never as a person', () => {
  const sender = senderOf(NEW_BOT, directoryMissing([]))

  expect(sender).toEqual({ ...NEW_BOT, kind: 'unknown' })
})

test('a reactor the realm cannot place reads as unknown, never as a person', () => {
  const target = Effect.runSync(
    messageToInboundEvents(
      messageMentioning(HERMES, MAINTAINER),
      directoryFor(HERMES, MAINTAINER),
      HERMES,
      PERMALINK_BASE,
      NO_RENDER,
    ),
  ).flatMap((e) => (e.kind === 'message-posted' ? [e.message.ref] : []))[0]
  if (target === undefined) throw new Error('no message ref')

  const event = Effect.runSync(
    reactionToInboundEvent(
      { id: 1, type: 'reaction', op: 'add', user_id: 77, message_id: 100, emoji_name: 'wave' },
      directoryMissing([]),
      target,
    ),
  )

  expect(event.kind === 'reaction-added' && event.by.kind).toBe('unknown')
})

test('MessageRefCache.get is None on miss and Some on hit', () => {
  const cache = createMessageRefCache()
  const id = '4242'
  const ref: MessageRef = {
    id: decodeMessageIdSync(id),
    channel: {
      id: decodeChannelIdSync('1'),
      name: decodeChannelNameSync('general'),
      permalink: ChannelPermalinkSchema.make('https://zulip.example.com/#narrow/channel/1-general'),
    },
    thread: Option.none(),
    permalink: MessagePermalinkSchema.make(
      'https://zulip.example.com/#narrow/channel/1-general/near/4242',
    ),
  }

  expect(cache.get(id)).toStrictEqual(Option.none())

  cache.set(id, ref)

  expect(cache.get(id)).toStrictEqual(Option.some(ref))
})

const dmRawEvent = (
  sender: Identity,
  recipients: ReadonlyArray<Identity>,
): {
  readonly [key: string]: unknown
} => ({
  id: 99,
  type: 'message',
  message: {
    id: 100,
    sender_id: Number(sender.id),
    sender_full_name: sender.name,
    type: 'private',
    display_recipient: recipients.map((r) => ({
      id: Number(r.id),
      email: `${r.name}@example.com`,
      full_name: r.name,
    })),
    subject: '',
    content: 'hi there',
    timestamp: 1_700_000_000,
  },
})

const channelRawEvent = (message: ParsedZulipMessage): { readonly [key: string]: unknown } => ({
  id: 99,
  type: 'message',
  message,
})

test('mapMessageEvent skips DM-shaped events instead of failing the parser', () => {
  // DMs arrive on the live events queue with `display_recipient` as the
  // recipient array, no `stream_id`, and an empty `subject` — the strict
  // schema would fail and the unhandled error would surface to the
  // producer's outer retry, churning the pump on every DM. The
  // events-queue narrow path cannot exclude DMs at source because
  // Zulip's /register drops negation (zerver/lib/narrow_helpers.py:
  // NeverNegatedNarrowTerm), so the gate has to live here.
  const directory = directoryFor(HERMES, MAINTAINER)
  const dm = dmRawEvent(MAINTAINER, [HERMES, MAINTAINER])

  const result = Effect.runSync(mapMessageEvent(dm, directory, HERMES, PERMALINK_BASE, NO_RENDER))
  expect(result).toEqual([])
})

test('mapMessageEvent skips events whose message field is not a channel-shaped object', () => {
  const directory = directoryFor(HERMES, MAINTAINER)

  expect(
    Effect.runSync(
      mapMessageEvent(
        { id: 1, type: 'message', message: null },
        directory,
        HERMES,
        PERMALINK_BASE,
        NO_RENDER,
      ),
    ),
  ).toEqual([])
  expect(
    Effect.runSync(
      mapMessageEvent(
        { id: 2, type: 'message', message: 'nope' },
        directory,
        HERMES,
        PERMALINK_BASE,
        NO_RENDER,
      ),
    ),
  ).toEqual([])
  expect(
    Effect.runSync(
      mapMessageEvent({ id: 3, type: 'message' }, directory, HERMES, PERMALINK_BASE, NO_RENDER),
    ),
  ).toEqual([])
})

test('mapMessageEvent parses channel-shaped events through messageToInboundEvents (regression)', () => {
  // Positive regression: a normal channel message must still flow through
  // the strict parser and emit a message-posted event. Guards the gate from
  // over-filtering.
  const directory = directoryFor(HERMES, MAINTAINER)
  const raw = channelRawEvent(messageMentioning(HERMES, MAINTAINER))

  const result = Effect.runSync(
    mapMessageEvent(raw, directory, HERMES, PERMALINK_BASE, rendering(HERMES)),
  )
  expect(result.some((e) => e.kind === 'message-posted')).toBe(true)
  expect(result.some((e) => e.kind === 'mention-received')).toBe(true)
})

// ---------------------------------------------------------------------------
// Iterator-level defence: shape-violating events must be logged
// and skipped, never escape the iterator. A ZodError escaping fetchBatch
// reaches startEventPump.reportFatal → process.exit(1), killing MCP for
// every bot in the realm. The patches below generalise the DM gate
// to any unforeseen schema drift.
// ---------------------------------------------------------------------------

type HttpHandlers = {
  readonly onPost?: (path: string, body?: Record<string, unknown>) => unknown
  readonly onGet?: (path: string, params?: Record<string, unknown>) => unknown
  /** Answers a drain of the rendering queue. Omitted, that queue is empty. */
  readonly onTakeRenderings?: (params: Record<string, unknown>) => unknown
}

const RENDERINGS = { queueId: 'q-renderings', lastEventId: 0 }
const REGISTERED_RENDERINGS = {
  result: 'success',
  queue_id: RENDERINGS.queueId,
  last_event_id: RENDERINGS.lastEventId,
}

const invokeHandler = <A>(
  schema: Schema.Decoder<A>,
  invoke: () => unknown,
): Effect.Effect<A, ZulipApiError | Schema.SchemaError> =>
  Effect.suspend((): Effect.Effect<A, ZulipApiError | Schema.SchemaError> => {
    try {
      return Schema.decodeUnknownEffect(schema)(invoke())
    } catch (e) {
      if (e instanceof ZulipApiError) return Effect.fail(e)
      throw e
    }
  })

const fakeHttp = (handlers: HttpHandlers): ZulipHttp =>
  ({
    post: <A>(
      path: string,
      schema: Schema.Decoder<A>,
      body?: Record<string, unknown>,
    ): Effect.Effect<A, ZulipApiError | Schema.SchemaError> => {
      if (handlers.onPost === undefined) {
        return Effect.die(new Error(`unexpected POST ${path}`))
      }
      const onPost = handlers.onPost
      return invokeHandler(schema, () =>
        body?.['apply_markdown'] === true ? REGISTERED_RENDERINGS : onPost(path, body),
      )
    },
    get: <A>(
      path: string,
      schema: Schema.Decoder<A>,
      params?: Record<string, unknown>,
    ): Effect.Effect<A, ZulipApiError | Schema.SchemaError> => {
      if (params?.['dont_block'] === true) {
        return invokeHandler(
          schema,
          () => handlers.onTakeRenderings?.(params) ?? { result: 'success', events: [] },
        )
      }
      if (handlers.onGet === undefined) {
        return Effect.die(new Error(`unexpected GET ${path}`))
      }
      const onGet = handlers.onGet
      return invokeHandler(schema, () => onGet(path, params))
    },
  }) as unknown as ZulipHttp

const REGISTER_SUCCESS = { result: 'success', queue_id: 'q-1', last_event_id: 7 }

const RAW_QUEUE_PARAMS = {
  event_types: JSON.stringify(['message', 'reaction', 'realm', 'realm_user']),
  fetch_event_types: '[]',
  apply_markdown: false,
}

const captureRegisterBody = (): {
  readonly http: ZulipHttp
  readonly captured: () => Record<string, unknown> | undefined
} => {
  let body: Record<string, unknown> | undefined
  const http = fakeHttp({
    onPost: (_path, requestBody) => {
      body = requestBody
      return REGISTER_SUCCESS
    },
  })
  return { http, captured: () => body }
}

test('registerQueue maps the response to an EventQueueCursor', async () => {
  const { http } = captureRegisterBody()
  const state = await runSilently(registerQueue(http))
  expect(state).toEqual({ queueId: 'q-1', lastEventId: 7, renderings: RENDERINGS })
})

test('registerQueue omits idle_queue_timeout when no timeout is supplied', async () => {
  const { http, captured } = captureRegisterBody()
  await runSilently(registerQueue(http))
  expect(captured()).toEqual(RAW_QUEUE_PARAMS)
})

test('registerQueue sends idle_queue_timeout when a timeout is supplied', async () => {
  const { http, captured } = captureRegisterBody()
  await runSilently(registerQueue(http, 3600))
  expect(captured()).toEqual({ ...RAW_QUEUE_PARAMS, idle_queue_timeout: 3600 })
})

// Zulip fixes a queue's narrow when it is registered, and a seat's
// subscriptions change afterwards. The queue must go out wide.
test('registerQueue never narrows the queue', async () => {
  const { http, captured } = captureRegisterBody()
  await runSilently(registerQueue(http, 100))
  expect(captured()).not.toHaveProperty('narrow')
})

const drainOne = (
  config: EventsConfig,
): Effect.Effect<{ readonly events: ReadonlyArray<InboundEvent> }> =>
  Effect.gen(function* () {
    const head = yield* Stream.runHead(inboxEvents(config))
    return { events: Option.isSome(head) ? [head.value] : [] }
  })

const drainN = (config: EventsConfig, n: number): Effect.Effect<ReadonlyArray<InboundEvent>> =>
  Stream.runCollect(Stream.take(inboxEvents(config), n))

/**
 * Drain the producer's first event under Effect's TestClock. The retry
 * backoff is now a real stock `Schedule` (capped exponential), so a
 * transient-failure test can't drain synchronously — the retry sleeps on
 * the virtual clock. Fork the drain, then advance the clock past the cap
 * enough times to clear every scheduled retry, then join. No real waits.
 */
const drainOneUnderTestClock = (
  config: EventsConfig,
  retries: number,
): Effect.Effect<{ readonly events: ReadonlyArray<InboundEvent> }> =>
  Effect.gen(function* () {
    const fiber = yield* Effect.forkChild(drainOne(config))
    // Each advance releases at most one scheduled retry sleep; advancing
    // by the 30s cap clears any single backoff regardless of which rung of
    // the exponential ramp it sits on.
    for (let i = 0; i <= retries; i += 1) {
      yield* TestClock.adjust(Duration.seconds(30))
    }
    return yield* Fiber.join(fiber)
  }).pipe(Effect.provide(TestClock.layer()))

const aChannelMessage = (overrides: Partial<ParsedZulipMessage> = {}): Record<string, unknown> => ({
  id: 100,
  sender_id: Number(MAINTAINER.id),
  sender_full_name: MAINTAINER.name,
  stream_id: 1,
  display_recipient: 'general',
  subject: 'topic',
  content: 'hi',
  timestamp: 1_700_000_000,
  ...overrides,
})

// 2-second per-test timeout: the fake HTTP resolves promptly, so an
// iterator-level test that lasts >2s has lost its way (typically the
// pump looping forever against an empty events stub) — fail fast
// instead of hanging the suite.
const ITERATOR_TEST_TIMEOUT_MS = 2_000

/**
 * Runs a producer effect with its diagnostics captured rather than printed.
 * The producer logs queue registration and every batch arrival at INFO by
 * design (comms-d51h), so an unwrapped run sprays those through the test
 * runner's output. Tests asserting on diagnostics provide their own
 * `captureLogger` inside, which is applied first and wins.
 */
const runSilently = <A, E>(effect: Effect.Effect<A, E>): Promise<A> =>
  Effect.runPromise(effect.pipe(Effect.provide(captureLogger([]))))

// Queue-state write half: the producer threads the idle timeout onto its own
// register and fires the persistence hooks so a long-idle resume can recover
// the queue. Register site (queueId) + per-poll advance (lastEventId) are the
// two writes the adapter persists to the per-session queue-state store.
test(
  'producer sends queueIdleTimeoutSecs as idle_queue_timeout on its lazy register',
  () =>
    runSilently(
      Effect.gen(function* () {
        let registerBody: Record<string, unknown> | undefined
        const config: EventsConfig = {
          permalinkBase: PERMALINK_BASE,
          http: fakeHttp({
            onPost: (_path, body) => {
              registerBody = body
              return { result: 'success', queue_id: 'q1', last_event_id: 0 }
            },
            onGet: () => ({
              result: 'success',
              events: [{ id: 5, type: 'message', message: aChannelMessage() }],
            }),
          }),
          resolveDirectory: () => Effect.succeed(directoryFor(HERMES, MAINTAINER)),
          boundIdentity: HERMES,
          messageRefCache: createMessageRefCache(),
          queueIdleTimeoutSecs: 3600,
        }
        yield* drainOne(config)
        expect(registerBody).toEqual({ ...RAW_QUEUE_PARAMS, idle_queue_timeout: 3600 })
      }),
    ),
  ITERATOR_TEST_TIMEOUT_MS,
)

test(
  'producer fires onQueueRegister with the freshly registered queue on lazy register',
  () =>
    runSilently(
      Effect.gen(function* () {
        const registered: EventQueueCursor[] = []
        const config: EventsConfig = {
          permalinkBase: PERMALINK_BASE,
          http: fakeHttp({
            onPost: () => ({ result: 'success', queue_id: 'q-fresh', last_event_id: 3 }),
            onGet: () => ({
              result: 'success',
              events: [{ id: 5, type: 'message', message: aChannelMessage() }],
            }),
          }),
          resolveDirectory: () => Effect.succeed(directoryFor(HERMES, MAINTAINER)),
          boundIdentity: HERMES,
          messageRefCache: createMessageRefCache(),
          onQueueRegister: (q) => Effect.sync(() => void registered.push(q)),
        }
        yield* drainOne(config)
        expect(registered).toEqual([{ queueId: 'q-fresh', lastEventId: 3, renderings: RENDERINGS }])
      }),
    ),
  ITERATOR_TEST_TIMEOUT_MS,
)

/**
 * Zulip does NOT report this setting as a plain `realm`/`update` with a
 * top-level `value`. `allow_message_editing` is special-cased alongside
 * `message_content_edit_limit_seconds` into `op: 'update_dict'` with the
 * value nested under `data` (zerver/actions/realm_settings.py — the
 * `message_edit_settings` branch). A decoder written to the `update`
 * shape matches nothing on a real realm, so the wire shape is pinned
 * here rather than left to the implementation's memory of the API.
 */
const aRealmEditingEvent = (allowed: boolean, id = 6): Record<string, unknown> => ({
  id,
  type: 'realm',
  op: 'update_dict',
  property: 'default',
  data: { allow_message_editing: allowed },
})

const realmSettingsConfig = (
  events: ReadonlyArray<Record<string, unknown>>,
  onRealmSettings: (settings: RealmSettings) => Effect.Effect<void>,
): EventsConfig => ({
  permalinkBase: PERMALINK_BASE,
  http: fakeHttp({
    onPost: () => ({ result: 'success', queue_id: 'q-realm', last_event_id: 0 }),
    onGet: () => ({ result: 'success', events }),
  }),
  resolveDirectory: () => Effect.succeed(directoryFor(HERMES, MAINTAINER)),
  boundIdentity: HERMES,
  messageRefCache: createMessageRefCache(),
  onRealmSettings,
})

test(
  'producer fires onRealmSettings when the realm turns message editing off',
  () =>
    Effect.runPromise(
      Effect.gen(function* () {
        const observed: RealmSettings[] = []
        yield* drainOne(
          realmSettingsConfig(
            [aRealmEditingEvent(false), { id: 7, type: 'message', message: aChannelMessage() }],
            (settings) => Effect.sync(() => void observed.push(settings)),
          ),
        )
        expect(observed).toEqual([{ editingAvailable: false }])
      }),
    ),
  ITERATOR_TEST_TIMEOUT_MS,
)

test(
  'producer fires onRealmSettings when the realm turns message editing back on',
  () =>
    Effect.runPromise(
      Effect.gen(function* () {
        const observed: RealmSettings[] = []
        yield* drainOne(
          realmSettingsConfig(
            [aRealmEditingEvent(true), { id: 7, type: 'message', message: aChannelMessage() }],
            (settings) => Effect.sync(() => void observed.push(settings)),
          ),
        )
        expect(observed).toEqual([{ editingAvailable: true }])
      }),
    ),
  ITERATOR_TEST_TIMEOUT_MS,
)

/**
 * The load-bearing consequence of the settings-signal ruling: a realm
 * settings change is not conversational and must never reach a consumer
 * as an `InboundEvent`. Every `InboundEvent` variant carries a message
 * and an originating identity, and `originatorId` / `identitiesIn` /
 * `renderEvent` are total over that union — a settings-shaped member
 * would make all three partial.
 */
test(
  'producer emits no InboundEvent for a realm settings change',
  () =>
    Effect.runPromise(
      Effect.gen(function* () {
        const events = yield* drainN(
          realmSettingsConfig(
            [aRealmEditingEvent(false), { id: 7, type: 'message', message: aChannelMessage() }],
            () => Effect.void,
          ),
          1,
        )
        expect(events.map((e) => e.kind)).toEqual(['message-posted'])
      }),
    ),
  ITERATOR_TEST_TIMEOUT_MS,
)

/**
 * A realm event for some other setting shares the `update_dict` envelope
 * but carries no `allow_message_editing` key. Firing the hook for it
 * would re-drive the tool list on every unrelated admin change.
 */
test(
  'producer ignores a realm event that does not carry the editing setting',
  () =>
    Effect.runPromise(
      Effect.gen(function* () {
        const observed: RealmSettings[] = []
        yield* drainOne(
          realmSettingsConfig(
            [
              {
                id: 6,
                type: 'realm',
                op: 'update_dict',
                property: 'default',
                data: { message_content_edit_limit_seconds: 600 },
              },
              { id: 7, type: 'message', message: aChannelMessage() },
            ],
            (settings) => Effect.sync(() => void observed.push(settings)),
          ),
        )
        expect(observed).toEqual([])
      }),
    ),
  ITERATOR_TEST_TIMEOUT_MS,
)

test(
  'producer fires onQueueAdvance with the per-poll maximum event id',
  () =>
    runSilently(
      Effect.gen(function* () {
        const advanced: number[] = []
        const config: EventsConfig = {
          permalinkBase: PERMALINK_BASE,
          http: fakeHttp({
            onPost: () => ({ result: 'success', queue_id: 'q1', last_event_id: 0 }),
            onGet: () => ({
              result: 'success',
              events: [
                { id: 5, type: 'message', message: aChannelMessage() },
                { id: 7, type: 'message', message: aChannelMessage({ id: 200 }) },
              ],
            }),
          }),
          resolveDirectory: () => Effect.succeed(directoryFor(HERMES, MAINTAINER)),
          boundIdentity: HERMES,
          messageRefCache: createMessageRefCache(),
          onQueueAdvance: (cursor) => Effect.sync(() => void advanced.push(cursor.lastEventId)),
        }
        yield* drainOne(config)
        expect(advanced).toContain(7)
      }),
    ),
  ITERATOR_TEST_TIMEOUT_MS,
)

test(
  'producer does not fire onQueueAdvance when a poll pulls the cursor nowhere',
  () =>
    runSilently(
      Effect.gen(function* () {
        // A poll that returns no events leaves maxId at the queue's
        // last_event_id — the guard must skip the (best-effort, but not free)
        // advance rather than re-reading the store on every idle long-poll.
        const advanced: number[] = []
        let getCalls = 0
        const config: EventsConfig = {
          permalinkBase: PERMALINK_BASE,
          http: fakeHttp({
            onPost: () => ({ result: 'success', queue_id: 'q1', last_event_id: 9 }),
            onGet: () => {
              getCalls += 1
              if (getCalls === 1) return { result: 'success', events: [] }
              return {
                result: 'success',
                events: [{ id: 12, type: 'message', message: aChannelMessage() }],
              }
            },
          }),
          resolveDirectory: () => Effect.succeed(directoryFor(HERMES, MAINTAINER)),
          boundIdentity: HERMES,
          messageRefCache: createMessageRefCache(),
          onQueueAdvance: (cursor) => Effect.sync(() => void advanced.push(cursor.lastEventId)),
        }
        yield* drainOne(config)
        // The empty first poll advanced nothing; only the id-12 event moved it.
        expect(advanced).toEqual([12])
      }),
    ),
  ITERATOR_TEST_TIMEOUT_MS,
)

// Resume-outcome one-shot: the read-half's rendezvous. When the adapter
// resumed from a persisted queue it wires onResumeOutcome so the seat's
// history catch-up runs ONLY when the queue was dead — a surviving queue
// replays the backlog natively and catch-up would double-deliver.
test(
  'producer fires onResumeOutcome(true) when the resume-poll succeeds',
  () =>
    runSilently(
      Effect.gen(function* () {
        const outcomes: boolean[] = []
        const config: EventsConfig = {
          permalinkBase: PERMALINK_BASE,
          http: fakeHttp({
            // initialQueue supplied → no register; the first GET is the resume poll.
            onGet: () => ({
              result: 'success',
              events: [{ id: 5, type: 'message', message: aChannelMessage() }],
            }),
          }),
          resolveDirectory: () => Effect.succeed(directoryFor(HERMES, MAINTAINER)),
          boundIdentity: HERMES,
          messageRefCache: createMessageRefCache(),
          initialQueue: { queueId: 'q-resumed', lastEventId: 4, renderings: RENDERINGS },
          onResumeOutcome: (replayed) => Effect.sync(() => void outcomes.push(replayed)),
        }
        yield* drainOne(config)
        expect(outcomes).toEqual([true])
      }),
    ),
  ITERATOR_TEST_TIMEOUT_MS,
)

test(
  'producer fires onResumeOutcome(false) when the resume-poll hits BAD_EVENT_QUEUE_ID',
  () =>
    runSilently(
      Effect.gen(function* () {
        const outcomes: boolean[] = []
        let getCalls = 0
        const config: EventsConfig = {
          permalinkBase: PERMALINK_BASE,
          http: fakeHttp({
            onPost: () => ({ result: 'success', queue_id: 'q-fresh', last_event_id: 0 }),
            onGet: () => {
              getCalls += 1
              if (getCalls === 1) {
                // The persisted queue is gone — resume poll fails.
                throw new ZulipApiError({
                  message: 'queue expired',
                  status: 400,
                  code: 'BAD_EVENT_QUEUE_ID',
                  retryAfter: undefined,
                })
              }
              return {
                result: 'success',
                events: [{ id: 9, type: 'message', message: aChannelMessage() }],
              }
            },
          }),
          resolveDirectory: () => Effect.succeed(directoryFor(HERMES, MAINTAINER)),
          boundIdentity: HERMES,
          messageRefCache: createMessageRefCache(),
          initialQueue: { queueId: 'q-dead', lastEventId: 4, renderings: RENDERINGS },
          onResumeOutcome: (replayed) => Effect.sync(() => void outcomes.push(replayed)),
        }
        yield* drainOne(config)
        expect(outcomes).toEqual([false])
      }),
    ),
  ITERATOR_TEST_TIMEOUT_MS,
)

test(
  'producer fires onResumeOutcome at most once — a mid-life BAD_EVENT_QUEUE_ID does not re-report',
  () =>
    runSilently(
      Effect.gen(function* () {
        const outcomes: boolean[] = []
        let getCalls = 0
        const config: EventsConfig = {
          permalinkBase: PERMALINK_BASE,
          http: fakeHttp({
            onPost: () => ({ result: 'success', queue_id: 'q-fresh', last_event_id: 0 }),
            onGet: () => {
              getCalls += 1
              // 1st poll succeeds (resume alive → true); 2nd poll dies mid-life;
              // 3rd poll recovers. The mid-life death must NOT re-report.
              if (getCalls === 2) {
                throw new ZulipApiError({
                  message: 'queue expired',
                  status: 400,
                  code: 'BAD_EVENT_QUEUE_ID',
                  retryAfter: undefined,
                })
              }
              return {
                result: 'success',
                events: [
                  { id: getCalls, type: 'message', message: aChannelMessage({ id: getCalls }) },
                ],
              }
            },
          }),
          resolveDirectory: () => Effect.succeed(directoryFor(HERMES, MAINTAINER)),
          boundIdentity: HERMES,
          messageRefCache: createMessageRefCache(),
          initialQueue: { queueId: 'q-resumed', lastEventId: 0, renderings: RENDERINGS },
          onResumeOutcome: (replayed) => Effect.sync(() => void outcomes.push(replayed)),
        }
        yield* drainN(config, 2)
        expect(outcomes).toEqual([true])
      }),
    ),
  ITERATOR_TEST_TIMEOUT_MS,
)

// The bounded-fallback verdict: a resuming seat (onResumeOutcome wired) whose
// FIRST poll never reaches a terminal success (Arm B) or BAD_EVENT_QUEUE_ID
// (Arm C) — here a non-BAD_EVENT_QUEUE_ID error that re-fails into the
// never-give-up retry — must not leave the resume-verdict latch pending forever.
// Without a fallback the pump retries the wedged poll indefinitely,
// onResumeOutcome is never called, and the seat's inline post/react await hangs.
// After RESUME_VERDICT_FALLBACK the producer reports `false` (no resume → history
// catch-up) so the await unblocks. The pump's own retry is untouched.
test(
  'producer fires onResumeOutcome(false) via the bounded fallback when the first resume-poll never terminates',
  () =>
    Effect.gen(function* () {
      const outcomes: boolean[] = []
      const logLines: string[] = []
      const config: EventsConfig = {
        permalinkBase: PERMALINK_BASE,
        http: fakeHttp({
          // initialQueue supplied → resumed=Some; the first GET is the resume
          // poll. A 502 with no BAD_EVENT_QUEUE_ID code re-fails into
          // defaultRetrySchedule, so neither Arm B nor Arm C ever fires.
          onGet: () => {
            throw new ZulipApiError({
              message: 'gateway blip',
              status: 502,
              code: undefined,
              retryAfter: undefined,
            })
          },
        }),
        resolveDirectory: () => Effect.succeed(directoryFor(HERMES, MAINTAINER)),
        boundIdentity: HERMES,
        messageRefCache: createMessageRefCache(),
        initialQueue: { queueId: 'q-wedged', lastEventId: 4, renderings: RENDERINGS },
        onResumeOutcome: (replayed) => Effect.sync(() => void outcomes.push(replayed)),
      }
      // The wedged poll retries forever, so the pump never completes: run it in
      // the background and drive the virtual clock past the fallback bound. The
      // captured logger keeps the retry breadcrumbs off stdout.
      const fiber = yield* Effect.forkChild(
        Stream.runDrain(inboxEvents(config)).pipe(Effect.provide(captureLogger(logLines))),
      )
      yield* TestClock.adjust(RESUME_VERDICT_FALLBACK)
      yield* Fiber.interrupt(fiber)
      expect(outcomes).toEqual([false])
      // The pump's never-give-up retry is untouched — it keeps re-polling the
      // wedged queue underneath; the fallback only de-starves the verdict.
      expect(logLines).toContain('commy zulip events: transient error (attempt 1): gateway blip')
    }).pipe(Effect.provide(TestClock.layer()), Effect.runPromise),
  ITERATOR_TEST_TIMEOUT_MS,
)

test(
  'producer re-persists the new queue via onQueueRegister after BAD_EVENT_QUEUE_ID',
  () =>
    runSilently(
      Effect.gen(function* () {
        // A dead queue forces a fresh register mid-stream — the new queueId must
        // be persisted too, or a resume would replay against the expired queue.
        const registered: EventQueueCursor[] = []
        let registerCalls = 0
        let getCalls = 0
        const config: EventsConfig = {
          permalinkBase: PERMALINK_BASE,
          http: fakeHttp({
            onPost: () => {
              registerCalls += 1
              return { result: 'success', queue_id: `q${registerCalls}`, last_event_id: 0 }
            },
            onGet: () => {
              getCalls += 1
              if (getCalls === 1) {
                throw new ZulipApiError({
                  message: 'queue expired',
                  status: 400,
                  code: 'BAD_EVENT_QUEUE_ID',
                  retryAfter: undefined,
                })
              }
              return {
                result: 'success',
                events: [{ id: 1, type: 'message', message: aChannelMessage({ id: 100 }) }],
              }
            },
          }),
          resolveDirectory: () => Effect.succeed(directoryFor(HERMES, MAINTAINER)),
          boundIdentity: HERMES,
          messageRefCache: createMessageRefCache(),
          queueIdleTimeoutSecs: 100,
          onQueueRegister: (q) => Effect.sync(() => void registered.push(q)),
        }
        yield* drainOne(config)
        // Two registers (initial + post-dead-queue); both persisted.
        expect(registered).toEqual([
          { queueId: 'q1', lastEventId: 0, renderings: RENDERINGS },
          { queueId: 'q2', lastEventId: 0, renderings: RENDERINGS },
        ])
      }),
    ),
  ITERATOR_TEST_TIMEOUT_MS,
)

test(
  'iterator skips malformed reaction event and yields subsequent valid events',
  () =>
    runSilently(
      Effect.gen(function* () {
        // Reaction missing required `user_id` field. The strict schema would
        // throw a ZodError that escapes fetchBatch — instead, safeParse + log +
        // skip keeps the iterator alive so the message event behind it still
        // surfaces to the pump.
        const lines: string[] = []
        let getCalls = 0
        const config: EventsConfig = {
          permalinkBase: PERMALINK_BASE,
          http: fakeHttp({
            onPost: () => ({ result: 'success', queue_id: 'q1', last_event_id: 0 }),
            onGet: () => {
              getCalls += 1
              if (getCalls === 1) {
                return {
                  result: 'success',
                  events: [
                    {
                      id: 11,
                      type: 'reaction',
                      op: 'add',
                      message_id: 100,
                      emoji_name: 'thumbs_up',
                    },
                    { id: 12, type: 'message', message: aChannelMessage() },
                  ],
                }
              }
              return { result: 'success', events: [] }
            },
          }),
          resolveDirectory: () => Effect.succeed(directoryFor(HERMES, MAINTAINER)),
          boundIdentity: HERMES,
          messageRefCache: createMessageRefCache(),
        }
        const { events } = yield* drainOne(config).pipe(Effect.provide(captureLogger(lines)))
        expect(events).toHaveLength(1)
        expect(events[0]?.kind).toBe('message-posted')
        expect(lines.some((l) => l.includes('id=11') && l.includes('reaction'))).toBe(true)
      }),
    ),
  ITERATOR_TEST_TIMEOUT_MS,
)

test(
  'iterator skips event whose message body fails strict schema',
  () =>
    runSilently(
      Effect.gen(function* () {
        // Channel-shaped event (stream_id present, passes the DM gate)
        // but with an empty subject — the strict zulipMessageContentSchema
        // requires subject.min(1).
        const lines: string[] = []
        let getCalls = 0
        const config: EventsConfig = {
          permalinkBase: PERMALINK_BASE,
          http: fakeHttp({
            onPost: () => ({ result: 'success', queue_id: 'q1', last_event_id: 0 }),
            onGet: () => {
              getCalls += 1
              if (getCalls === 1) {
                return {
                  result: 'success',
                  events: [
                    { id: 21, type: 'message', message: aChannelMessage({ subject: '' }) },
                    { id: 22, type: 'message', message: aChannelMessage({ id: 101 }) },
                  ],
                }
              }
              return { result: 'success', events: [] }
            },
          }),
          resolveDirectory: () => Effect.succeed(directoryFor(HERMES, MAINTAINER)),
          boundIdentity: HERMES,
          messageRefCache: createMessageRefCache(),
        }
        const { events } = yield* drainOne(config).pipe(Effect.provide(captureLogger(lines)))
        expect(events).toHaveLength(1)
        const first = events[0]
        expect(first?.kind).toBe('message-posted')
        if (first?.kind === 'message-posted') {
          expect(String(first.message.ref.id)).toBe('101')
        }
        expect(lines.some((l) => l.includes('id=21'))).toBe(true)
      }),
    ),
  ITERATOR_TEST_TIMEOUT_MS,
)

test(
  'iterator skips reaction whose cache-miss lookup returns a malformed message',
  () =>
    runSilently(
      Effect.gen(function* () {
        // The reaction is well-formed; the cache misses; fetchMessageRef hits
        // /messages/100 and the returned message fails zulipMessageContentSchema
        // (subject=''). The reaction is logged + skipped and the iterator survives.
        const lines: string[] = []
        let getCalls = 0
        const config: EventsConfig = {
          permalinkBase: PERMALINK_BASE,
          http: fakeHttp({
            onPost: () => ({ result: 'success', queue_id: 'q1', last_event_id: 0 }),
            onGet: (path) => {
              if (path === '/messages/100') {
                return { result: 'success', message: aChannelMessage({ id: 100, subject: '' }) }
              }
              getCalls += 1
              if (getCalls === 1) {
                return {
                  result: 'success',
                  events: [
                    {
                      id: 31,
                      type: 'reaction',
                      op: 'add',
                      user_id: 5,
                      message_id: 100,
                      emoji_name: 'tada',
                    },
                    { id: 32, type: 'message', message: aChannelMessage({ id: 200 }) },
                  ],
                }
              }
              return { result: 'success', events: [] }
            },
          }),
          resolveDirectory: () => Effect.succeed(directoryFor(HERMES, MAINTAINER)),
          boundIdentity: HERMES,
          messageRefCache: createMessageRefCache(),
        }
        const { events } = yield* drainOne(config).pipe(Effect.provide(captureLogger(lines)))
        expect(events).toHaveLength(1)
        expect(events[0]?.kind).toBe('message-posted')
        expect(lines.some((l) => l.includes('id=31') && l.includes('reaction'))).toBe(true)
      }),
    ),
  ITERATOR_TEST_TIMEOUT_MS,
)

/** A queue holding two reactions to message 100, which no seat has seen, then message 200. */
const reactionToUnseenMessage = (lookUpTarget: () => unknown): EventsConfig => ({
  permalinkBase: PERMALINK_BASE,
  http: fakeHttp({
    onPost: () => ({ result: 'success', queue_id: 'q1', last_event_id: 0 }),
    onGet: (path, params) =>
      path === '/messages/100'
        ? lookUpTarget()
        : {
            result: 'success',
            events: [
              ...['tada', 'eyes'].map((emoji_name, i) => ({
                id: 31 + i,
                type: 'reaction',
                op: 'add',
                user_id: Number(MAINTAINER.id),
                message_id: 100,
                emoji_name,
              })),
              { id: 33, type: 'message', message: aChannelMessage({ id: 200 }) },
            ].filter((e) => e.id > Number(params?.['last_event_id'])),
          },
  }),
  resolveDirectory: () => Effect.succeed(directoryFor(HERMES, MAINTAINER)),
  boundIdentity: HERMES,
  messageRefCache: createMessageRefCache(),
})

test(
  'a reaction to a message the realm no longer holds is dropped, and nothing waits for it',
  () =>
    runSilently(
      Effect.gen(function* () {
        const { events } = yield* drainOne(
          reactionToUnseenMessage(() => {
            throw new ZulipApiError({
              message: 'Invalid message(s)',
              status: 400,
              code: 'BAD_REQUEST',
              retryAfter: undefined,
            })
          }),
        )
        expect(events.map((e) => e.kind)).toEqual(['message-posted'])
      }),
    ),
  ITERATOR_TEST_TIMEOUT_MS,
)

test(
  'two reactions to one unseen message look it up once',
  () =>
    runSilently(
      Effect.gen(function* () {
        let lookups = 0
        const config = reactionToUnseenMessage(() => {
          lookups += 1
          return { result: 'success', message: aChannelMessage({ id: 100 }) }
        })
        const events = yield* drainN(config, 3)
        expect(events.map((e) => e.kind)).toEqual([
          'reaction-added',
          'reaction-added',
          'message-posted',
        ])
        expect(lookups).toBe(1)
      }),
    ),
  ITERATOR_TEST_TIMEOUT_MS,
)

test(
  'a reaction whose target the realm could not serve is delivered once it can',
  () =>
    runSilently(
      Effect.gen(function* () {
        let lookups = 0
        const config = reactionToUnseenMessage(() => {
          lookups += 1
          if (lookups > 1) return { result: 'success', message: aChannelMessage({ id: 100 }) }
          throw new ZulipApiError({
            message: 'gateway blip',
            status: 502,
            code: undefined,
            retryAfter: undefined,
          })
        })
        const { events } = yield* drainOneUnderTestClock(config, 1)
        expect(events).toMatchObject([
          { kind: 'reaction-added', emoji: 'tada', target: { id: '100' } },
        ])
      }),
    ),
  ITERATOR_TEST_TIMEOUT_MS,
)

// The rendering decides who was mentioned, so a message without one can neither
// be reported as mentioning nobody nor hold up the messages behind it.
test(
  'a message whose rendering never reached the queue is read from history, and nothing waits for it',
  () =>
    runSilently(
      Effect.gen(function* () {
        const historyReads: string[] = []
        const config: EventsConfig = {
          permalinkBase: PERMALINK_BASE,
          http: fakeHttp({
            onPost: () => ({ result: 'success', queue_id: 'q1', last_event_id: 0 }),
            onTakeRenderings: () => ({
              result: 'success',
              events: [
                {
                  id: 1,
                  type: 'message',
                  message: { id: 101, content: '<p>no mention in <code>code</code></p>' },
                },
              ],
            }),
            onGet: (path) => {
              if (path.startsWith('/messages/')) {
                historyReads.push(path)
                return {
                  result: 'success',
                  message: {
                    content:
                      '<p><span class="user-mention" data-user-id="9">@hermes-agent</span></p>',
                  },
                }
              }
              return {
                result: 'success',
                events: [
                  {
                    id: 1,
                    type: 'message',
                    message: aChannelMessage({ id: 100, content: '@**hermes-agent**' }),
                  },
                  {
                    id: 2,
                    type: 'message',
                    message: aChannelMessage({ id: 101, content: '@**nobody**' }),
                  },
                ],
              }
            },
          }),
          resolveDirectory: () => Effect.succeed(directoryFor(HERMES, MAINTAINER)),
          boundIdentity: HERMES,
        }
        const events = yield* drainN(config, 3)
        expect(events.map((e) => e.kind)).toEqual([
          'message-posted',
          'mention-received',
          'message-posted',
        ])
        expect(historyReads).toEqual(['/messages/100'])
      }),
    ),
  ITERATOR_TEST_TIMEOUT_MS,
)

test(
  'iterator advances queue past a malformed event so it is not re-delivered',
  () =>
    runSilently(
      Effect.gen(function* () {
        // Queue-advance is the difference between "skip-once" and "stuck loop".
        // After a malformed event id=41 is skipped, the next /events poll must
        // send last_event_id >= 41 — otherwise Zulip re-delivers the same bad
        // event forever and the iterator never makes progress.
        const polls: number[] = []
        let getCalls = 0
        const config: EventsConfig = {
          permalinkBase: PERMALINK_BASE,
          http: fakeHttp({
            onPost: () => ({ result: 'success', queue_id: 'q1', last_event_id: 0 }),
            onGet: (_path, params) => {
              if (params !== undefined && 'last_event_id' in params) {
                polls.push(Number(params['last_event_id']))
              }
              getCalls += 1
              if (getCalls === 1) {
                return {
                  result: 'success',
                  events: [
                    { id: 41, type: 'reaction', op: 'add', message_id: 100 }, // malformed
                    { id: 42, type: 'message', message: aChannelMessage() },
                  ],
                }
              }
              return {
                result: 'success',
                events: [{ id: 43, type: 'message', message: aChannelMessage({ id: 200 }) }],
              }
            },
          }),
          resolveDirectory: () => Effect.succeed(directoryFor(HERMES, MAINTAINER)),
          boundIdentity: HERMES,
          messageRefCache: createMessageRefCache(),
        }
        // Take 2 events: first drains batch 1 (malformed skipped, msg id=42
        // yielded); second triggers batch 2 poll — must carry last_event_id>=42.
        // Capture (and discard) the skip diagnostic so it doesn't reach STDERR.
        yield* drainN(config, 2).pipe(Effect.provide(captureLogger([])))
        // First poll on a freshly-registered queue is last_event_id=0; the
        // Second poll proves queue advanced past the malformed event.
        expect(polls.length).toBeGreaterThanOrEqual(2)
        expect(polls[1]).toBeGreaterThanOrEqual(42)
      }),
    ),
  ITERATOR_TEST_TIMEOUT_MS,
)

// ---------------------------------------------------------------------------
// Transparent gap-replay on BAD_EVENT_QUEUE_ID: when Zulip
// invalidates the events queue (TTL expiry, manual invalidation, etc.) the
// iterator re-registers — but anything posted during the dead window is lost
// from the live stream. Wire a `replay(since)` callback into EventsConfig that
// the iterator invokes on BAD_EVENT_QUEUE_ID; the returned events are emitted
// with `replayed: true` so the event-pump can surface them as
// `<channel ... replayed="true">` blocks. Without this the consumer sees an
// invisible message gap whenever a queue dies.
// ---------------------------------------------------------------------------

test(
  'iterator calls replay() on BAD_EVENT_QUEUE_ID and emits gap events flagged replayed=true',
  () =>
    runSilently(
      Effect.gen(function* () {
        let registerCalls = 0
        let getCalls = 0
        let replayCalledWith: number | undefined
        const gapEvent: InboundEvent = {
          kind: 'message-posted',
          message: {
            ref: {
              id: decodeMessageIdSync('150'),
              channel: {
                id: decodeChannelIdSync('1'),
                name: decodeChannelNameSync('general'),
                permalink: ChannelPermalinkSchema.make(
                  'https://zulip.example.com/#narrow/channel/1-general',
                ),
              },
              thread: Option.some({
                name: decodeThreadNameSync('topic'),
                resolved: false,
                permalink: ThreadPermalinkSchema.make(
                  'https://zulip.example.com/#narrow/channel/1-general/topic/topic',
                ),
              }),
              permalink: MessagePermalinkSchema.make(
                'https://zulip.example.com/#narrow/channel/1-general/topic/topic/near/150',
              ),
            },
            sender: MAINTAINER,
            body: decodeMessageBodySync('posted while the queue was dead'),
            ts: decodeTimestampSync(1500),
            mentions: [],
            reactions: [],
          },
        }
        const config: EventsConfig = {
          permalinkBase: PERMALINK_BASE,
          http: fakeHttp({
            onPost: () => {
              registerCalls += 1
              return { result: 'success', queue_id: `q${registerCalls}`, last_event_id: 0 }
            },
            onGet: () => {
              getCalls += 1
              if (getCalls === 1) {
                // Live message at ts=1000 establishes the last-seen watermark.
                return {
                  result: 'success',
                  events: [
                    {
                      id: 1,
                      type: 'message',
                      message: aChannelMessage({ id: 100, timestamp: 1000 }),
                    },
                  ],
                }
              }
              if (getCalls === 2) {
                throw new ZulipApiError({
                  message: 'queue expired',
                  status: 400,
                  code: 'BAD_EVENT_QUEUE_ID',
                  retryAfter: undefined,
                })
              }
              // Third poll: the new queue carries a live message at ts=2000.
              return {
                result: 'success',
                events: [
                  {
                    id: 1,
                    type: 'message',
                    message: aChannelMessage({ id: 200, timestamp: 2000 }),
                  },
                ],
              }
            },
          }),
          resolveDirectory: () => Effect.succeed(directoryFor(HERMES, MAINTAINER)),
          boundIdentity: HERMES,
          messageRefCache: createMessageRefCache(),
          replay: (since) =>
            Effect.sync(() => {
              replayCalledWith = since
              return [gapEvent]
            }),
        }
        const collected = yield* drainN(config, 3)
        expect(collected).toHaveLength(3)
        // First is live.
        expect(collected[0]?.kind).toBe('message-posted')
        if (collected[0]?.kind === 'message-posted') {
          expect(collected[0].replayed).toBeUndefined()
          expect(String(collected[0].message.ref.id)).toBe('100')
        }
        // Second came from the replay path — must carry replayed=true.
        expect(collected[1]?.kind).toBe('message-posted')
        if (collected[1]?.kind === 'message-posted') {
          expect(collected[1].replayed).toBe(true)
          expect(String(collected[1].message.ref.id)).toBe('150')
        }
        // Third is live again on the freshly registered queue.
        expect(collected[2]?.kind).toBe('message-posted')
        if (collected[2]?.kind === 'message-posted') {
          expect(collected[2].replayed).toBeUndefined()
          expect(String(collected[2].message.ref.id)).toBe('200')
        }
        // Replay called with the last-seen timestamp from the live stream.
        expect(replayCalledWith).toBe(1000)
        // Two registers: initial + post-BAD_EVENT_QUEUE_ID.
        expect(registerCalls).toBe(2)
      }),
    ),
  ITERATOR_TEST_TIMEOUT_MS,
)

// A message posted while the pump is recovering from BAD_EVENT_QUEUE_ID must
// land in one of the two sets that recovery collects: the replay snapshot
// (everything up to the instant that HTTP call was served) or the fresh
// queue's stream (everything after `POST /register` fixed its baseline). It
// falls between them if replay is fetched first, because the snapshot's upper
// bound is open and nothing carries the boundary across to the register.
//
// The fake below is deliberately order-agnostic: the window message is posted
// by whichever recovery call runs first, so the test models the realm rather
// than the implementation. Registering first makes the window over-inclusive
// — the message can appear both replayed and live — which is the same trade
// the lower edge already makes (`timestamp >= since`), and the pump's dedup
// absorbs it.
test(
  'iterator does not lose a message posted between the replay snapshot and the new queue baseline',
  () =>
    Effect.runPromise(
      Effect.gen(function* () {
        let registerCalls = 0
        let getCalls = 0
        let windowMessageExists = false
        // Fires at the end of both recovery calls; only the first to run wins,
        // so the message always lands strictly inside the recovery window.
        const postWindowMessageOnce = (): void => {
          windowMessageExists = true
        }
        const channel = {
          id: decodeChannelIdSync('1'),
          name: decodeChannelNameSync('general'),
          permalink: ChannelPermalinkSchema.make(
            'https://zulip.example.com/#narrow/channel/1-general',
          ),
        }
        const thread = Option.some({
          name: decodeThreadNameSync('topic'),
          resolved: false,
          permalink: ThreadPermalinkSchema.make(
            'https://zulip.example.com/#narrow/channel/1-general/topic/topic',
          ),
        })
        const historicalEvent = (id: number, ts: number, body: string): InboundEvent => ({
          kind: 'message-posted',
          message: {
            ref: {
              id: decodeMessageIdSync(String(id)),
              channel,
              thread,
              permalink: MessagePermalinkSchema.make(
                `https://zulip.example.com/#narrow/channel/1-general/topic/topic/near/${id}`,
              ),
            },
            sender: MAINTAINER,
            body: decodeMessageBodySync(body),
            ts: decodeTimestampSync(ts),
            mentions: [],
            reactions: [],
          },
        })
        // Queue event id 5 is the window message; 6 is the message that proves
        // the new queue is streaming normally afterwards.
        const WINDOW_MESSAGE_QUEUE_EVENT_ID = 5
        const config: EventsConfig = {
          permalinkBase: PERMALINK_BASE,
          http: fakeHttp({
            onPost: () => {
              registerCalls += 1
              // The realm's baseline at the instant /register is served: if the
              // window message already exists it is behind the baseline and the
              // new queue will never replay it.
              const lastEventId = windowMessageExists ? WINDOW_MESSAGE_QUEUE_EVENT_ID : 4
              if (registerCalls > 1) postWindowMessageOnce()
              return {
                result: 'success',
                queue_id: `q${registerCalls}`,
                last_event_id: lastEventId,
              }
            },
            onGet: (_path, params) => {
              getCalls += 1
              if (getCalls === 1) {
                return {
                  result: 'success',
                  events: [
                    {
                      id: 1,
                      type: 'message',
                      message: aChannelMessage({ id: 100, timestamp: 1000 }),
                    },
                  ],
                }
              }
              if (getCalls === 2) {
                throw new ZulipApiError({
                  message: 'queue expired',
                  status: 400,
                  code: 'BAD_EVENT_QUEUE_ID',
                  retryAfter: undefined,
                })
              }
              // The new queue serves only what is past the baseline it was
              // registered with.
              const baseline = Number(params?.['last_event_id'] ?? 0)
              const live = [
                {
                  id: WINDOW_MESSAGE_QUEUE_EVENT_ID,
                  type: 'message',
                  message: aChannelMessage({ id: 175, timestamp: 1750 }),
                },
                {
                  id: 6,
                  type: 'message',
                  message: aChannelMessage({ id: 200, timestamp: 2000 }),
                },
              ].filter((evt) => evt.id > baseline)
              return { result: 'success', events: live }
            },
          }),
          resolveDirectory: () => Effect.succeed(directoryFor(HERMES, MAINTAINER)),
          boundIdentity: HERMES,
          messageRefCache: createMessageRefCache(),
          replay: (since) =>
            Effect.sync(() => {
              // Snapshot semantics: what the realm holds at the instant the
              // call is served, with an open upper bound.
              const history = [
                historicalEvent(150, 1500, 'posted while the queue was dead'),
                ...(windowMessageExists
                  ? [historicalEvent(175, 1750, 'posted during queue recovery')]
                  : []),
              ]
              postWindowMessageOnce()
              return history.filter((evt) =>
                evt.kind === 'message-posted' ? Number(evt.message.ts) >= since : true,
              )
            }),
        }
        const collected = yield* drainN(config, 3)
        const ids = collected.flatMap((evt) =>
          evt.kind === 'message-posted' ? [String(evt.message.ref.id)] : [],
        )
        expect(ids).toContain('175')
        // Two registers: initial + post-BAD_EVENT_QUEUE_ID.
        expect(registerCalls).toBe(2)
      }),
    ),
  ITERATOR_TEST_TIMEOUT_MS,
)

test(
  'iterator skips replay() when no replay callback configured (back-compat)',
  () =>
    runSilently(
      Effect.gen(function* () {
        // BAD_EVENT_QUEUE_ID is handled by silent re-register, no replay call
        // attempted.
        let registerCalls = 0
        let getCalls = 0
        const config: EventsConfig = {
          permalinkBase: PERMALINK_BASE,
          http: fakeHttp({
            onPost: () => {
              registerCalls += 1
              return { result: 'success', queue_id: `q${registerCalls}`, last_event_id: 0 }
            },
            onGet: () => {
              getCalls += 1
              if (getCalls === 1) {
                throw new ZulipApiError({
                  message: 'queue expired',
                  status: 400,
                  code: 'BAD_EVENT_QUEUE_ID',
                  retryAfter: undefined,
                })
              }
              return {
                result: 'success',
                events: [
                  {
                    id: 1,
                    type: 'message',
                    message: aChannelMessage({ id: 100, timestamp: 1000 }),
                  },
                ],
              }
            },
          }),
          resolveDirectory: () => Effect.succeed(directoryFor(HERMES, MAINTAINER)),
          boundIdentity: HERMES,
          messageRefCache: createMessageRefCache(),
          // No `replay` field — iterator should skip gap-fill entirely.
        }
        const { events } = yield* drainOne(config)
        expect(events).toHaveLength(1)
        expect(events[0]?.kind).toBe('message-posted')
        if (events[0]?.kind === 'message-posted') {
          expect(events[0].replayed).toBeUndefined()
        }
        expect(registerCalls).toBe(2)
      }),
    ),
  ITERATOR_TEST_TIMEOUT_MS,
)

test(
  'iterator skips replay() when no live message has been seen yet',
  () =>
    runSilently(
      Effect.gen(function* () {
        // If the queue dies before any live message lands, there is no
        // last-seen timestamp to anchor the replay window — skip the call
        // entirely rather than backfill arbitrarily far. The Zulip /messages
        // endpoint caps `num_before` and an unbounded replay would drown the
        // session in old history that was never meant to be live.
        let registerCalls = 0
        let getCalls = 0
        let replayCalls = 0
        const config: EventsConfig = {
          permalinkBase: PERMALINK_BASE,
          http: fakeHttp({
            onPost: () => {
              registerCalls += 1
              return { result: 'success', queue_id: `q${registerCalls}`, last_event_id: 0 }
            },
            onGet: () => {
              getCalls += 1
              if (getCalls === 1) {
                throw new ZulipApiError({
                  message: 'queue expired',
                  status: 400,
                  code: 'BAD_EVENT_QUEUE_ID',
                  retryAfter: undefined,
                })
              }
              return {
                result: 'success',
                events: [
                  {
                    id: 1,
                    type: 'message',
                    message: aChannelMessage({ id: 100, timestamp: 2000 }),
                  },
                ],
              }
            },
          }),
          resolveDirectory: () => Effect.succeed(directoryFor(HERMES, MAINTAINER)),
          boundIdentity: HERMES,
          messageRefCache: createMessageRefCache(),
          replay: () =>
            Effect.sync(() => {
              replayCalls += 1
              return []
            }),
        }
        const { events } = yield* drainOne(config)
        expect(events).toHaveLength(1)
        expect(replayCalls).toBe(0)
        expect(registerCalls).toBe(2)
      }),
    ),
  ITERATOR_TEST_TIMEOUT_MS,
)

test(
  'iterator logs gap-replay failure via the InboxError tag and recovers on the next poll',
  () =>
    runSilently(
      Effect.gen(function* () {
        // The replay callback is typed Effect<…, InboxError>: when it fails,
        // the gap-replay log path renders the error through its `_tag`, not a
        // string-coerced `unknown`. A replay failure is non-fatal — the
        // producer re-registers and the next live message still surfaces.
        let registerCalls = 0
        let getCalls = 0
        const logLines: string[] = []
        const config: EventsConfig = {
          permalinkBase: PERMALINK_BASE,
          http: fakeHttp({
            onPost: () => {
              registerCalls += 1
              return { result: 'success', queue_id: `q${registerCalls}`, last_event_id: 0 }
            },
            onGet: () => {
              getCalls += 1
              if (getCalls === 1) {
                return {
                  result: 'success',
                  events: [
                    {
                      id: 1,
                      type: 'message',
                      message: aChannelMessage({ id: 100, timestamp: 1000 }),
                    },
                  ],
                }
              }
              if (getCalls === 2) {
                throw new ZulipApiError({
                  message: 'queue expired',
                  status: 400,
                  code: 'BAD_EVENT_QUEUE_ID',
                  retryAfter: undefined,
                })
              }
              return {
                result: 'success',
                events: [
                  {
                    id: 1,
                    type: 'message',
                    message: aChannelMessage({ id: 200, timestamp: 2000 }),
                  },
                ],
              }
            },
          }),
          resolveDirectory: () => Effect.succeed(directoryFor(HERMES, MAINTAINER)),
          boundIdentity: HERMES,
          messageRefCache: createMessageRefCache(),
          replay: () =>
            Effect.fail(new InboxError({ operation: 'replay', cause: 'realm offline' })),
        }
        const collected = yield* drainN(config, 2).pipe(Effect.provide(captureLogger(logLines)))
        // Live message before the gap, then the live message after re-register.
        // The replay produced nothing (it failed), so no replayed events land.
        expect(collected).toHaveLength(2)
        expect(String((collected[0] as { message: { ref: { id: unknown } } }).message.ref.id)).toBe(
          '100',
        )
        expect(String((collected[1] as { message: { ref: { id: unknown } } }).message.ref.id)).toBe(
          '200',
        )
        // The failure is rendered via the InboxError tag + its message.
        expect(logLines).toContain(
          'commy zulip events: gap-replay failed after BAD_EVENT_QUEUE_ID (InboxError): realm offline',
        )
        expect(registerCalls).toBe(2)
      }),
    ),
  ITERATOR_TEST_TIMEOUT_MS,
)

// ---------------------------------------------------------------------------
// Producer-level retry + breadcrumb: non-recoverable substrate
// hiccups (network failure, 500-class ZulipApiError, response-shape parse
// drift) drive an internal capped-exponential `Schedule` retry inside the
// producer. The Stream's E channel stays `never`; the breadcrumb format is
// `transient error (attempt N): <message>` and (on first event after
// recovery) `reconnected after N transient error(s)`. The backoff is a real
// `Schedule` on the virtual clock, so the drain runs under TestClock.
// ---------------------------------------------------------------------------

test('producer retries on transient ZulipApiError and emits transient/reconnect breadcrumbs', () =>
  runSilently(
    Effect.gen(function* () {
      let getCalls = 0
      const logLines: string[] = []
      const config: EventsConfig = {
        permalinkBase: PERMALINK_BASE,
        http: fakeHttp({
          onPost: () => ({ result: 'success', queue_id: 'q1', last_event_id: 0 }),
          onGet: () => {
            getCalls += 1
            if (getCalls === 1) {
              throw new ZulipApiError({
                message: 'The operation timed out.',
                status: 500,
                code: undefined,
                retryAfter: undefined,
              })
            }
            return {
              result: 'success',
              events: [
                {
                  id: 1,
                  type: 'message',
                  message: aChannelMessage({ id: 100, timestamp: 1000 }),
                },
              ],
            }
          },
        }),
        resolveDirectory: () => Effect.succeed(directoryFor(HERMES, MAINTAINER)),
        boundIdentity: HERMES,
        messageRefCache: createMessageRefCache(),
      }
      const { events } = yield* drainOneUnderTestClock(config, 1).pipe(
        Effect.provide(captureLogger(logLines)),
      )
      expect(events).toHaveLength(1)
      expect(getCalls).toBeGreaterThanOrEqual(2)
      // Filtered to the retry breadcrumbs: the producer also emits queue
      // register and per-batch arrival lines (comms-d51h), and this test is
      // about the breadcrumb pair and its order, not the whole record.
      expect(
        logLines.filter(
          (line) => line.includes('transient error') || line.includes('reconnected after'),
        ),
      ).toEqual([
        'commy zulip events: transient error (attempt 1): The operation timed out.',
        'commy zulip events: reconnected after 1 transient error',
      ])
    }),
  ))

test('producer survives multiple consecutive transient failures before recovery', () =>
  runSilently(
    Effect.gen(function* () {
      let getCalls = 0
      const logLines: string[] = []
      const config: EventsConfig = {
        permalinkBase: PERMALINK_BASE,
        http: fakeHttp({
          onPost: () => ({ result: 'success', queue_id: 'q1', last_event_id: 0 }),
          onGet: () => {
            getCalls += 1
            if (getCalls <= 5) {
              throw new ZulipApiError({
                message: `fail-${getCalls}`,
                status: 500,
                code: undefined,
                retryAfter: undefined,
              })
            }
            return {
              result: 'success',
              events: [
                {
                  id: 1,
                  type: 'message',
                  message: aChannelMessage({ id: 100, timestamp: 1000 }),
                },
              ],
            }
          },
        }),
        resolveDirectory: () => Effect.succeed(directoryFor(HERMES, MAINTAINER)),
        boundIdentity: HERMES,
        messageRefCache: createMessageRefCache(),
      }
      const { events } = yield* drainOneUnderTestClock(config, 5).pipe(
        Effect.provide(captureLogger(logLines)),
      )
      expect(events).toHaveLength(1)
      expect(getCalls).toBe(6)
      expect(logLines.filter((l) => l.startsWith('commy zulip events: transient error'))).toEqual([
        'commy zulip events: transient error (attempt 1): fail-1',
        'commy zulip events: transient error (attempt 2): fail-2',
        'commy zulip events: transient error (attempt 3): fail-3',
        'commy zulip events: transient error (attempt 4): fail-4',
        'commy zulip events: transient error (attempt 5): fail-5',
      ])
      expect(logLines).toContain('commy zulip events: reconnected after 5 transient errors')
    }),
  ))

test('default retry schedule is exponential and caps at 30s', () =>
  runSilently(
    Effect.gen(function* () {
      // The reconnect backoff must be a cap, not a floor: delays grow
      // 1s, 2s, 4s, 8s, 16s then hold at 30s — early transient blips
      // recover fast and a long outage settles at a 30s ceiling. This is
      // min(exponential, spaced(30s)) selects the shorter delay, giving the
      // cap. (`Schedule.max` would give the longer — a 30s floor.)
      const delays = yield* replayDelays(
        defaultRetrySchedule,
        Arr.makeBy(8, () => undefined),
      )
      expect(delays.map(Duration.toMillis)).toEqual([
        1000, 2000, 4000, 8000, 16000, 30000, 30000, 30000,
      ])
    }).pipe(Effect.provide(TestClock.layer())),
  ))

test('catch-up retry schedule doubles from a minute and caps at ten, give or take its jitter', () =>
  runSilently(
    Effect.gen(function* () {
      const delays = yield* replayDelays(
        catchUpRetrySchedule,
        Arr.makeBy(7, () => undefined),
      )
      const unjittered = [1, 2, 4, 8, 10, 10, 10].map(Duration.minutes)
      expect(delays).toHaveLength(unjittered.length)
      for (const [delay, minutes] of Arr.zip(delays, unjittered)) {
        expect(Duration.toMillis(delay)).toBeGreaterThanOrEqual(Duration.toMillis(minutes) * 0.8)
        expect(Duration.toMillis(delay)).toBeLessThanOrEqual(Duration.toMillis(minutes) * 1.2)
      }
      expect(delays).not.toEqual(unjittered)
    }).pipe(Effect.provide(TestClock.layer())),
  ))

test('producer fires each retry only after its capped-exponential backoff elapses', () =>
  runSilently(
    Effect.gen(function* () {
      // Behavioural proof of the cap through the live producer: after each
      // transient failure the next poll fires only once the virtual clock
      // advances by that rung's backoff. Six failures exercise the full
      // ramp — 1s, 2s, 4s, 8s, 16s — and then the 6th retry, which an
      // uncapped exponential would delay 32s, fires at the 30s ceiling.
      // Advancing by just under each delay must not release the poll;
      // reaching it must. A floor (intersect → max) would stall every
      // early retry behind a full 30s and fail at the first rung.
      const perRungDelaysMs = [1000, 2000, 4000, 8000, 16000, 30000]
      let getCalls = 0
      const config: EventsConfig = {
        permalinkBase: PERMALINK_BASE,
        http: fakeHttp({
          onPost: () => ({ result: 'success', queue_id: 'q1', last_event_id: 0 }),
          onGet: () => {
            getCalls += 1
            if (getCalls <= perRungDelaysMs.length) {
              throw new ZulipApiError({
                message: `fail-${getCalls}`,
                status: 500,
                code: undefined,
                retryAfter: undefined,
              })
            }
            return {
              result: 'success',
              events: [
                { id: 1, type: 'message', message: aChannelMessage({ id: 100, timestamp: 1000 }) },
              ],
            }
          },
        }),
        resolveDirectory: () => Effect.succeed(directoryFor(HERMES, MAINTAINER)),
        boundIdentity: HERMES,
        messageRefCache: createMessageRefCache(),
      }
      yield* Effect.gen(function* () {
        const fiber = yield* Effect.forkChild(drainOne(config))
        // First poll fires immediately (no delay before attempt 1).
        yield* TestClock.adjust(Duration.zero)
        expect(getCalls).toBe(1)
        for (const [rung, delayMs] of perRungDelaysMs.entries()) {
          // Just under the rung's backoff: the retry must stay parked.
          yield* TestClock.adjust(Duration.millis(delayMs - 1))
          expect(getCalls).toBe(rung + 1)
          // Crossing the threshold releases exactly one more poll.
          yield* TestClock.adjust(Duration.millis(1))
          expect(getCalls).toBe(rung + 2)
        }
        const { events } = yield* Fiber.join(fiber)
        expect(events).toHaveLength(1)
        expect(getCalls).toBe(perRungDelaysMs.length + 1)
      }).pipe(Effect.provide(Layer.merge(TestClock.layer(), captureLogger([]))))
    }),
  ))

test('producer surfaces non-Error rejections via the ZulipApiError message in the transient-error log', () =>
  runSilently(
    Effect.gen(function* () {
      let getCalls = 0
      const logLines: string[] = []
      const config: EventsConfig = {
        permalinkBase: PERMALINK_BASE,
        http: fakeHttp({
          onPost: () => ({ result: 'success', queue_id: 'q1', last_event_id: 0 }),
          onGet: () => {
            getCalls += 1
            if (getCalls === 1) {
              throw new ZulipApiError({
                message: 'plain string rejection',
                status: 500,
                code: undefined,
                retryAfter: undefined,
              })
            }
            return {
              result: 'success',
              events: [
                {
                  id: 1,
                  type: 'message',
                  message: aChannelMessage({ id: 100, timestamp: 1000 }),
                },
              ],
            }
          },
        }),
        resolveDirectory: () => Effect.succeed(directoryFor(HERMES, MAINTAINER)),
        boundIdentity: HERMES,
        messageRefCache: createMessageRefCache(),
      }
      yield* drainOneUnderTestClock(config, 1).pipe(Effect.provide(captureLogger(logLines)))
      expect(logLines).toContain(
        'commy zulip events: transient error (attempt 1): plain string rejection',
      )
    }),
  ))

test('producer logs a rate-limit backoff breadcrumb when /events returns HTTP 429', () =>
  runSilently(
    Effect.gen(function* () {
      // The 429 branch sleeps for retry_after and returns an empty chunk —
      // it bypasses the transient-error breadcrumb path, so without an
      // explicit log a rate-limit stall is indistinguishable from a hang.
      // Pin the warning breadcrumb so the backoff stays observable.
      let getCalls = 0
      const logLines: string[] = []
      const config: EventsConfig = {
        permalinkBase: PERMALINK_BASE,
        http: fakeHttp({
          onPost: () => ({ result: 'success', queue_id: 'q1', last_event_id: 0 }),
          onGet: () => {
            getCalls += 1
            if (getCalls === 1) {
              throw new ZulipApiError({
                message: 'rate limited',
                status: 429,
                code: undefined,
                retryAfter: 7,
              })
            }
            return {
              result: 'success',
              events: [
                { id: 1, type: 'message', message: aChannelMessage({ id: 100, timestamp: 1000 }) },
              ],
            }
          },
        }),
        resolveDirectory: () => Effect.succeed(directoryFor(HERMES, MAINTAINER)),
        boundIdentity: HERMES,
        messageRefCache: createMessageRefCache(),
      }
      const { events } = yield* drainOneUnderTestClock(config, 1).pipe(
        Effect.provide(captureLogger(logLines)),
      )
      expect(events).toHaveLength(1)
      expect(logLines).toContain(
        'commy zulip events: rate-limited on /events (429), backing off 7s',
      )
    }),
  ))

test(
  'producer records queue registration and per-batch arrival, so a missing event is attributable',
  () =>
    runSilently(
      Effect.gen(function* () {
        // comms-d51h: without these two lines, "the event never reached this
        // seat" and "the seat received it and dropped it" look identical from
        // outside — the ambiguity that stalled comms-9iro.
        const lines: string[] = []
        const config: EventsConfig = {
          permalinkBase: PERMALINK_BASE,
          http: fakeHttp({
            onPost: () => ({ result: 'success', queue_id: 'q-77', last_event_id: 40 }),
            onGet: () => ({
              result: 'success',
              events: [{ id: 41, type: 'message', message: aChannelMessage() }],
            }),
          }),
          resolveDirectory: () => Effect.succeed(directoryFor(HERMES, MAINTAINER)),
          boundIdentity: HERMES,
          messageRefCache: createMessageRefCache(),
        }
        yield* drainOne(config).pipe(Effect.provide(captureLogger(lines)))

        const registered = lines.find((line) => line.includes('registered queue_id='))
        expect(registered).toBeDefined()
        expect(registered).toContain('queue_id=q-77')
        expect(registered).toContain('last_event_id=40')

        const batch = lines.find((line) => line.includes('batch queue_id='))
        expect(batch).toBeDefined()
        expect(batch).toContain('ids=[41]')
        expect(batch).toContain('received=1')
      }),
    ),
  ITERATOR_TEST_TIMEOUT_MS,
)

test(
  'a re-register after an expired queue leaves a record naming the fresh queue',
  () =>
    runSilently(
      Effect.gen(function* () {
        // comms-d51h. A (re-)register is the one moment a seat can silently
        // lose its backlog, so it must leave a trace — otherwise a gap in the
        // record looks like a quiet realm.
        const lines: string[] = []
        let getCalls = 0
        const config: EventsConfig = {
          permalinkBase: PERMALINK_BASE,
          http: fakeHttp({
            onPost: () => ({ result: 'success', queue_id: 'q-wide', last_event_id: 0 }),
            onGet: () => {
              getCalls += 1
              if (getCalls === 1) {
                throw new ZulipApiError({
                  message: 'queue expired',
                  status: 400,
                  code: 'BAD_EVENT_QUEUE_ID',
                  retryAfter: undefined,
                })
              }
              return {
                result: 'success',
                events: [{ id: 1, type: 'message', message: aChannelMessage({ id: 100 }) }],
              }
            },
          }),
          resolveDirectory: () => Effect.succeed(directoryFor(HERMES, MAINTAINER)),
          currentRegistration: Effect.succeedSome({
            queueId: 'q-stale',
            lastEventId: 0,
            renderings: RENDERINGS,
          }),
          boundIdentity: HERMES,
          messageRefCache: createMessageRefCache(),
        }
        yield* drainOne(config).pipe(Effect.provide(captureLogger(lines)))

        const registered = lines.find((line) => line.includes('registered queue_id=q-wide'))
        expect(registered).toBeDefined()
        expect(registered).toContain('last_event_id=0')
      }),
    ),
  ITERATOR_TEST_TIMEOUT_MS,
)

test(
  'a producer that takes over a dead queue registers one replacement and hears what follows',
  () =>
    runSilently(
      Effect.gen(function* () {
        const registrationNamed = (queueId: string) =>
          Option.some({ queueId, lastEventId: 0, renderings: RENDERINGS })
        const registration = yield* Ref.make(registrationNamed('q-first'))
        let registered = 0
        const polled: string[] = []
        const config: EventsConfig = {
          permalinkBase: PERMALINK_BASE,
          http: fakeHttp({
            onPost: () => {
              registered += 1
              return { result: 'success', queue_id: `q-fresh-${registered}`, last_event_id: 0 }
            },
            onGet: (_path, params) => {
              const queueId = String(params?.['queue_id'])
              polled.push(queueId)
              if (queueId === 'q-taken-over' && polled.length < 20) {
                throw new ZulipApiError({
                  message: 'queue expired',
                  status: 400,
                  code: 'BAD_EVENT_QUEUE_ID',
                  retryAfter: undefined,
                })
              }
              return {
                result: 'success',
                events: [{ id: 1, type: 'message', message: aChannelMessage({ id: 100 }) }],
              }
            },
          }),
          resolveDirectory: () => Effect.succeed(directoryFor(HERMES, MAINTAINER)),
          currentRegistration: Ref.getAndSet(registration, registrationNamed('q-taken-over')),
        }
        yield* drainOne(config)
        expect(polled).toEqual(['q-taken-over', 'q-fresh-1'])
        expect(registered).toBe(1)
      }),
    ),
  ITERATOR_TEST_TIMEOUT_MS,
)

test(
  'a producer whose first poll is refused keeps the queue it registered',
  () =>
    runSilently(
      Effect.gen(function* () {
        let registered = 0
        let polls = 0
        const config: EventsConfig = {
          permalinkBase: PERMALINK_BASE,
          http: fakeHttp({
            onPost: () => {
              registered += 1
              return { result: 'success', queue_id: `q-${registered}`, last_event_id: 0 }
            },
            onGet: () => {
              polls += 1
              if (polls <= 3) {
                throw new ZulipApiError({
                  message: 'slow down',
                  status: 429,
                  code: 'RATE_LIMIT_HIT',
                  retryAfter: 0,
                })
              }
              return {
                result: 'success',
                events: [{ id: 1, type: 'message', message: aChannelMessage({ id: 100 }) }],
              }
            },
          }),
          resolveDirectory: () => Effect.succeed(directoryFor(HERMES, MAINTAINER)),
        }
        yield* drainOne(config)
        expect(polls).toBe(4)
        expect(registered).toBe(1)
      }),
    ),
  ITERATOR_TEST_TIMEOUT_MS,
)

test(
  'a mid-stream queue adoption is recorded, not left to be inferred from the next batch line',
  () =>
    runSilently(
      Effect.gen(function* () {
        // comms-gh88.5. The adoption path (comms-gh88.4) swaps the polled queue
        // without going through `registerFreshQueue`, so it is the one queue
        // change that leaves no register line. The adopted id does surface in
        // the next batch line, but that makes an operator deduce the swap from
        // two adjacent observations — the producer knows it happened and should
        // say so.
        const lines: string[] = []
        let registration: EventQueueCursor = {
          queueId: 'q-producer',
          lastEventId: 0,
          renderings: RENDERINGS,
        }
        let getCalls = 0
        const config: EventsConfig = {
          permalinkBase: PERMALINK_BASE,
          http: fakeHttp({
            onPost: () => ({ result: 'success', queue_id: 'q-unused', last_event_id: 0 }),
            onGet: () => {
              getCalls += 1
              // The inbox registers between the first and second poll, so the
              // second step reads a registration that differs from the observed
              // one.
              if (getCalls === 1) {
                registration = { queueId: 'q-inbox', lastEventId: 0, renderings: RENDERINGS }
              }
              return {
                result: 'success',
                events: [
                  {
                    id: getCalls,
                    type: 'message',
                    message: aChannelMessage({ id: 100 + getCalls }),
                  },
                ],
              }
            },
          }),
          resolveDirectory: () => Effect.succeed(directoryFor(HERMES, MAINTAINER)),
          initialQueue: { queueId: 'q-producer', lastEventId: 0, renderings: RENDERINGS },
          currentRegistration: Effect.sync(() => Option.some(registration)),
          boundIdentity: HERMES,
          messageRefCache: createMessageRefCache(),
        }
        yield* drainN(config, 2).pipe(Effect.provide(captureLogger(lines)))

        const adopted = lines.find((line) => line.includes('adopted queue_id='))
        expect(adopted).toBeDefined()
        expect(adopted).toContain('queue_id=q-inbox')
        expect(adopted).toContain('replaced=q-producer')
      }),
    ),
  ITERATOR_TEST_TIMEOUT_MS,
)
