import { expect, test } from 'bun:test'
import { captureLogger } from '@commy/core/logging'
import type {
  Identity,
  IdentityId as IdentityIdType,
  InboundEvent,
  Message,
  MessageInbox,
  MessageRef,
  RealmSettings,
} from '@commy/core/ports'
import {
  ChannelPermalinkSchema,
  decodeChannelIdSync,
  decodeChannelNameSync,
  decodeDisplayNameSync,
  decodeEmojiSync,
  decodeIdentityIdSync,
  decodeMessageBodySync,
  decodeMessageIdSync,
  decodeThreadNameSync,
  decodeTimestampSync,
  MessagePermalinkSchema,
  ThreadPermalinkSchema,
  userMentions,
} from '@commy/core/ports'
import { Client } from '@modelcontextprotocol/sdk/client/index.js'
import { InMemoryTransport } from '@modelcontextprotocol/sdk/inMemory.js'
import { Effect, Option, Queue, Ref, References, Schema, Stream } from 'effect'
import { TestClock } from 'effect/testing'
import { channelNotifier, startEventPump } from './event-pump.ts'
import type { ChannelEventPayload } from './events.ts'
import { buildMcpServer } from './mcp-server.ts'

const BOT_ID: IdentityIdType = decodeIdentityIdSync('bot-42')

/**
 * Runs a pump effect with its diagnostics captured rather than printed. The
 * pump logs every delivery and every drop at INFO by design — that record is
 * the point of comms-d51h — so an unwrapped run would spray those lines
 * through the test runner's output. Tests that assert on diagnostics provide
 * their own `captureLogger` inside, which is applied first and wins.
 */
const runSilently = <A, E>(effect: Effect.Effect<A, E>): Promise<A> =>
  Effect.runPromise(effect.pipe(Effect.provide(captureLogger([]))))

const paymentsThread = Option.some({
  name: decodeThreadNameSync('payments'),
  resolved: false,
  permalink: ThreadPermalinkSchema.make(
    'https://zulip.example.com/#narrow/channel/9-home/topic/payments',
  ),
})

const sender: Identity = {
  id: decodeIdentityIdSync('user-7'),
  name: decodeDisplayNameSync('Carol'),
  kind: 'human',
}

const msg = (overrides: Partial<Message> = {}): Message => ({
  ref: {
    id: decodeMessageIdSync('msg-1'),
    channel: {
      id: decodeChannelIdSync('chan-9'),
      name: decodeChannelNameSync('home'),
      permalink: ChannelPermalinkSchema.make('https://zulip.example.com/#narrow/channel/home'),
    },
    thread: paymentsThread,
    permalink: MessagePermalinkSchema.make(
      'https://zulip.example.com/#narrow/channel/home/topic/payments/near/1',
    ),
  },
  sender,
  body: decodeMessageBodySync('hello'),
  ts: decodeTimestampSync(1715450000),
  mentions: [],
  reactions: [],
  ...overrides,
})

const ref: MessageRef = {
  id: decodeMessageIdSync('msg-1'),
  channel: {
    id: decodeChannelIdSync('chan-9'),
    name: decodeChannelNameSync('home'),
    permalink: ChannelPermalinkSchema.make('https://zulip.example.com/#narrow/channel/home'),
  },
  thread: Option.none(),
  permalink: MessagePermalinkSchema.make('https://zulip.example.com/#narrow/channel/home/near/1'),
}

interface QueueInboxOptions {
  readonly events: ReadonlyArray<InboundEvent>
  readonly closeAfterDrain?: boolean
}

interface QueueInboxHandle {
  readonly inbox: MessageInbox
  push(event: InboundEvent): void
  end(): void
}

const queueInbox = (options: QueueInboxOptions = { events: [] }): QueueInboxHandle => {
  const queue: InboundEvent[] = [...options.events]
  let activeEmit: ((event: InboundEvent) => void) | undefined
  let activeEnd: (() => void) | undefined
  let ended = options.closeAfterDrain === true

  const inbox: MessageInbox = {
    subscribe: () => Effect.void,
    unsubscribe: () => Effect.void,
    subscriptions: () => Effect.succeed([]),
    settingsChanges: () => Stream.empty,
    events: () =>
      Stream.callback<InboundEvent>((emit) => {
        for (const ev of queue) Queue.offerUnsafe(emit, ev)
        queue.length = 0
        if (ended) {
          Queue.endUnsafe(emit)
          return Effect.void
        }
        const onEvent = (event: InboundEvent): void => {
          Queue.offerUnsafe(emit, event)
        }
        const onEnd = (): void => {
          Queue.endUnsafe(emit)
        }
        activeEmit = onEvent
        activeEnd = onEnd
        return Effect.addFinalizer(() =>
          Effect.sync(() => {
            if (activeEmit === onEvent) activeEmit = undefined
            if (activeEnd === onEnd) activeEnd = undefined
          }),
        )
      }),
    replay: () => Effect.succeed([]),
  }

  return {
    inbox,
    push: (event) => {
      if (activeEmit !== undefined) activeEmit(event)
      else queue.push(event)
    },
    end: () => {
      ended = true
      if (activeEnd !== undefined) activeEnd()
    },
  }
}

const collectingNotifier = (): {
  readonly notifier: (payload: ChannelEventPayload) => Promise<void>
  readonly calls: ChannelEventPayload[]
} => {
  const calls: ChannelEventPayload[] = []
  return {
    calls,
    notifier: async (payload) => {
      calls.push(payload)
    },
  }
}

/**
 * Run a pump test against a deterministic clock. `TestContext` installs
 * Effect's `TestClock`; `TestClock.setTime` pins `Clock.currentTimeMillis`
 * to `seconds * 1000` so the reaction timestamps the pump stamps from the
 * clock land on a fixed value — replacing the old `now: () => seconds`
 * injection seam. Used only by tests that render a reaction (the sole
 * clock-reading path); message/cancel tests stay on the live clock since
 * they assert no timestamp or rely on real `Effect.sleep`.
 */
const runWithClockSeconds = <A, E>(seconds: number, effect: Effect.Effect<A, E>): Promise<A> =>
  runSilently(
    TestClock.setTime(seconds * 1000).pipe(
      Effect.andThen(effect),
      Effect.provide(TestClock.layer()),
    ),
  )

/**
 * The settings signal rides its own stream, so the pump has to consume it
 * as well as `events()`. It carries no message and is never rendered — the
 * assertion is that the handler saw it and the notifier did not.
 */
test('pump reports realm settings changes without notifying the consumer', () =>
  Effect.runPromise(
    Effect.gen(function* () {
      const observed: RealmSettings[] = []
      const collector = collectingNotifier()
      const inbox: MessageInbox = {
        subscribe: () => Effect.void,
        unsubscribe: () => Effect.void,
        subscriptions: () => Effect.succeed([]),
        settingsChanges: () => Stream.make({ editingAvailable: false }),
        events: () => Stream.empty,
        replay: () => Effect.succeed([]),
      }
      const handle = yield* startEventPump({
        inbox,
        notifier: collector.notifier,
        getBotIdentityId: () => BOT_ID,
        onRealmSettings: (settings) => Effect.sync(() => void observed.push(settings)),
      })
      yield* handle.done
      expect(observed).toEqual([{ editingAvailable: false }])
      expect(collector.calls).toHaveLength(0)
    }),
  ))

test('pump filters out events that fail the narrow predicate', () =>
  runSilently(
    Effect.gen(function* () {
      const events: InboundEvent[] = [
        { kind: 'message-posted', message: msg({ body: decodeMessageBodySync('kept') }) },
        {
          kind: 'message-posted',
          message: msg({
            body: decodeMessageBodySync('dropped'),
            ref: {
              id: decodeMessageIdSync('msg-2'),
              channel: {
                id: decodeChannelIdSync('chan-other'),
                name: decodeChannelNameSync('other'),
                permalink: ChannelPermalinkSchema.make(
                  'https://zulip.example.com/#narrow/channel/other',
                ),
              },
              thread: Option.none(),
              permalink: MessagePermalinkSchema.make(
                'https://zulip.example.com/#narrow/channel/other/near/2',
              ),
            },
          }),
        },
      ]
      const inbox = queueInbox({ events, closeAfterDrain: true })
      const collector = collectingNotifier()
      const handle = yield* startEventPump({
        inbox: inbox.inbox,
        notifier: collector.notifier,
        getBotIdentityId: () => BOT_ID,
        match: (event) =>
          event.kind === 'message-posted' && event.message.ref.channel.name === 'home',
      })
      yield* handle.done
      expect(collector.calls).toHaveLength(1)
      expect(collector.calls[0]?.content).toBe('kept')
    }),
  ))

test('pump drops message-posted whose sender is the bound bot identity (self-echo)', () =>
  runSilently(
    Effect.gen(function* () {
      const selfSender: Identity = {
        id: BOT_ID,
        name: decodeDisplayNameSync('cc-bot'),
        kind: 'agent',
      }
      const events: InboundEvent[] = [
        {
          kind: 'message-posted',
          message: msg({ body: decodeMessageBodySync('self'), sender: selfSender }),
        },
        { kind: 'message-posted', message: msg({ body: decodeMessageBodySync('other') }) },
      ]
      const inbox = queueInbox({ events, closeAfterDrain: true })
      const collector = collectingNotifier()
      const handle = yield* startEventPump({
        inbox: inbox.inbox,
        notifier: collector.notifier,
        getBotIdentityId: () => BOT_ID,
      })
      yield* handle.done
      expect(collector.calls).toHaveLength(1)
      expect(collector.calls[0]?.content).toBe('other')
    }),
  ))

test('pump drops mention-received whose message sender is the bound bot identity', () =>
  runSilently(
    Effect.gen(function* () {
      const selfSender: Identity = {
        id: BOT_ID,
        name: decodeDisplayNameSync('cc-bot'),
        kind: 'agent',
      }
      const alice: Identity = {
        id: decodeIdentityIdSync('user-11'),
        name: decodeDisplayNameSync('Alice'),
        kind: 'agent',
      }
      const inbox = queueInbox({
        events: [
          {
            kind: 'mention-received',
            message: msg({ sender: selfSender, mentions: userMentions([alice]) }),
            mentions: userMentions([alice]),
          },
        ],
        closeAfterDrain: true,
      })
      const collector = collectingNotifier()
      const handle = yield* startEventPump({
        inbox: inbox.inbox,
        notifier: collector.notifier,
        getBotIdentityId: () => BOT_ID,
      })
      yield* handle.done
      expect(collector.calls).toHaveLength(0)
    }),
  ))

test('pump drops reaction-added whose actor is the bound bot identity', () =>
  runWithClockSeconds(
    1715450010,
    Effect.gen(function* () {
      const selfActor: Identity = {
        id: BOT_ID,
        name: decodeDisplayNameSync('cc-bot'),
        kind: 'agent',
      }
      const inbox = queueInbox({
        events: [
          { kind: 'reaction-added', target: ref, emoji: decodeEmojiSync('tada'), by: selfActor },
          { kind: 'reaction-added', target: ref, emoji: decodeEmojiSync('wave'), by: sender },
        ],
        closeAfterDrain: true,
      })
      const collector = collectingNotifier()
      const handle = yield* startEventPump({
        inbox: inbox.inbox,
        notifier: collector.notifier,
        getBotIdentityId: () => BOT_ID,
      })
      yield* handle.done
      expect(collector.calls).toHaveLength(1)
      expect(collector.calls[0]?.content).toBe('[reaction add] wave')
    }),
  ))

test('pump drops reaction-removed whose actor is the bound bot identity', () =>
  runWithClockSeconds(
    1715450020,
    Effect.gen(function* () {
      const selfActor: Identity = {
        id: BOT_ID,
        name: decodeDisplayNameSync('cc-bot'),
        kind: 'agent',
      }
      const inbox = queueInbox({
        events: [
          { kind: 'reaction-removed', target: ref, emoji: decodeEmojiSync('tada'), by: selfActor },
        ],
        closeAfterDrain: true,
      })
      const collector = collectingNotifier()
      const handle = yield* startEventPump({
        inbox: inbox.inbox,
        notifier: collector.notifier,
        getBotIdentityId: () => BOT_ID,
      })
      yield* handle.done
      expect(collector.calls).toHaveLength(0)
    }),
  ))

test('pump delivers self-shaped events when bot identity is unknown (pre-acquire)', () =>
  runSilently(
    Effect.gen(function* () {
      const selfSender: Identity = {
        id: BOT_ID,
        name: decodeDisplayNameSync('cc-bot'),
        kind: 'agent',
      }
      const inbox = queueInbox({
        events: [
          {
            kind: 'message-posted',
            message: msg({ body: decodeMessageBodySync('pre-acquire'), sender: selfSender }),
          },
        ],
        closeAfterDrain: true,
      })
      const collector = collectingNotifier()
      const handle = yield* startEventPump({
        inbox: inbox.inbox,
        notifier: collector.notifier,
        getBotIdentityId: () => undefined,
      })
      yield* handle.done
      expect(collector.calls).toHaveLength(1)
      expect(collector.calls[0]?.content).toBe('pre-acquire')
    }),
  ))

test('pump sets mentioned="true" when the bound bot is in the mention list', () =>
  runSilently(
    Effect.gen(function* () {
      const bot: Identity = { id: BOT_ID, name: decodeDisplayNameSync('cc-bot'), kind: 'agent' }
      const inbox = queueInbox({
        events: [{ kind: 'message-posted', message: msg({ mentions: userMentions([bot]) }) }],
        closeAfterDrain: true,
      })
      const collector = collectingNotifier()
      const handle = yield* startEventPump({
        inbox: inbox.inbox,
        notifier: collector.notifier,
        getBotIdentityId: () => BOT_ID,
      })
      yield* handle.done
      expect(collector.calls).toHaveLength(1)
      expect(collector.calls[0]?.meta['mentioned']).toBe('true')
    }),
  ))

test('pump omits mentioned (and never surfaces bot_identity_id) when getBotIdentityId returns undefined', () =>
  runSilently(
    Effect.gen(function* () {
      const bot: Identity = { id: BOT_ID, name: decodeDisplayNameSync('cc-bot'), kind: 'agent' }
      const inbox = queueInbox({
        events: [{ kind: 'message-posted', message: msg({ mentions: userMentions([bot]) }) }],
        closeAfterDrain: true,
      })
      const collector = collectingNotifier()
      const handle = yield* startEventPump({
        inbox: inbox.inbox,
        notifier: collector.notifier,
        getBotIdentityId: () => undefined,
      })
      yield* handle.done
      expect(collector.calls).toHaveLength(1)
      expect(collector.calls[0]?.meta).not.toHaveProperty('mentioned')
      expect(collector.calls[0]?.meta).not.toHaveProperty('bot_identity_id')
    }),
  ))

test('pump dispatches message-posted as a formatMessage payload', () =>
  runSilently(
    Effect.gen(function* () {
      const inbox = queueInbox({
        events: [{ kind: 'message-posted', message: msg() }],
        closeAfterDrain: true,
      })
      const collector = collectingNotifier()
      const handle = yield* startEventPump({
        inbox: inbox.inbox,
        notifier: collector.notifier,
        getBotIdentityId: () => BOT_ID,
      })
      yield* handle.done
      expect(collector.calls).toHaveLength(1)
      expect(collector.calls[0]?.content).toBe('hello')
      expect(collector.calls[0]?.meta['message_id']).toBe('msg-1')
      expect(collector.calls[0]?.meta['sender_name']).toBe('Carol')
    }),
  ))

test('pump dispatches mention-received with mentions meta populated', () =>
  runSilently(
    Effect.gen(function* () {
      const alice: Identity = {
        id: decodeIdentityIdSync('user-11'),
        name: decodeDisplayNameSync('Alice'),
        kind: 'agent',
      }
      const inbox = queueInbox({
        events: [
          {
            kind: 'mention-received',
            message: msg({ mentions: userMentions([alice]) }),
            mentions: userMentions([alice]),
          },
        ],
        closeAfterDrain: true,
      })
      const collector = collectingNotifier()
      const handle = yield* startEventPump({
        inbox: inbox.inbox,
        notifier: collector.notifier,
        getBotIdentityId: () => BOT_ID,
      })
      yield* handle.done
      expect(collector.calls).toHaveLength(1)
      expect(collector.calls[0]?.meta['mentions']).toBe('Alice')
    }),
  ))

test('pump dispatches reaction-added as a formatReaction payload with clock timestamp', () =>
  runWithClockSeconds(
    1715450010,
    Effect.gen(function* () {
      const inbox = queueInbox({
        events: [
          { kind: 'reaction-added', target: ref, emoji: decodeEmojiSync('tada'), by: sender },
        ],
        closeAfterDrain: true,
      })
      const collector = collectingNotifier()
      const handle = yield* startEventPump({
        inbox: inbox.inbox,
        notifier: collector.notifier,
        getBotIdentityId: () => BOT_ID,
      })
      yield* handle.done
      expect(collector.calls).toHaveLength(1)
      expect(collector.calls[0]?.content).toBe('[reaction add] tada')
      expect(collector.calls[0]?.meta['ts']).toBe('1715450010')
      expect(collector.calls[0]?.meta['reaction_action']).toBe('add')
    }),
  ))

test('pump dispatches reaction-removed as a formatReaction payload', () =>
  runWithClockSeconds(
    1715450020,
    Effect.gen(function* () {
      const inbox = queueInbox({
        events: [
          { kind: 'reaction-removed', target: ref, emoji: decodeEmojiSync('tada'), by: sender },
        ],
        closeAfterDrain: true,
      })
      const collector = collectingNotifier()
      const handle = yield* startEventPump({
        inbox: inbox.inbox,
        notifier: collector.notifier,
        getBotIdentityId: () => BOT_ID,
      })
      yield* handle.done
      expect(collector.calls).toHaveLength(1)
      expect(collector.calls[0]?.content).toBe('[reaction remove] tada')
      expect(collector.calls[0]?.meta['reaction_action']).toBe('remove')
    }),
  ))

test('pump calls rememberIdentity with the sender of a message-posted event', () =>
  runSilently(
    Effect.gen(function* () {
      const inbox = queueInbox({
        events: [{ kind: 'message-posted', message: msg() }],
        closeAfterDrain: true,
      })
      const collector = collectingNotifier()
      const remembered: Identity[] = []
      const handle = yield* startEventPump({
        inbox: inbox.inbox,
        notifier: collector.notifier,
        getBotIdentityId: () => BOT_ID,
        rememberIdentity: (identity) => {
          remembered.push(identity)
        },
      })
      yield* handle.done
      expect(remembered).toEqual([sender])
    }),
  ))

test('pump calls rememberIdentity with sender + mentions of a mention-received event', () =>
  runSilently(
    Effect.gen(function* () {
      const alice: Identity = {
        id: decodeIdentityIdSync('user-11'),
        name: decodeDisplayNameSync('Alice'),
        kind: 'agent',
      }
      const bob: Identity = {
        id: decodeIdentityIdSync('user-12'),
        name: decodeDisplayNameSync('Bob'),
        kind: 'agent',
      }
      const inbox = queueInbox({
        events: [
          {
            kind: 'mention-received',
            message: msg({ mentions: userMentions([alice, bob]) }),
            mentions: userMentions([alice]),
          },
        ],
        closeAfterDrain: true,
      })
      const collector = collectingNotifier()
      const remembered: Identity[] = []
      const handle = yield* startEventPump({
        inbox: inbox.inbox,
        notifier: collector.notifier,
        getBotIdentityId: () => BOT_ID,
        rememberIdentity: (identity) => {
          remembered.push(identity)
        },
      })
      yield* handle.done
      const rememberedIds = new Set(remembered.map((i) => i.id))
      expect(rememberedIds).toEqual(new Set([sender.id, alice.id, bob.id]))
    }),
  ))

test('pump calls rememberIdentity with the actor of a reaction-added event', () =>
  runWithClockSeconds(
    1715450010,
    Effect.gen(function* () {
      const inbox = queueInbox({
        events: [
          { kind: 'reaction-added', target: ref, emoji: decodeEmojiSync('tada'), by: sender },
        ],
        closeAfterDrain: true,
      })
      const collector = collectingNotifier()
      const remembered: Identity[] = []
      const handle = yield* startEventPump({
        inbox: inbox.inbox,
        notifier: collector.notifier,
        getBotIdentityId: () => BOT_ID,
        rememberIdentity: (identity) => {
          remembered.push(identity)
        },
      })
      yield* handle.done
      expect(remembered).toEqual([sender])
    }),
  ))

test('pump calls rememberIdentity with the actor of a reaction-removed event', () =>
  runWithClockSeconds(
    1715450020,
    Effect.gen(function* () {
      const inbox = queueInbox({
        events: [
          { kind: 'reaction-removed', target: ref, emoji: decodeEmojiSync('tada'), by: sender },
        ],
        closeAfterDrain: true,
      })
      const collector = collectingNotifier()
      const remembered: Identity[] = []
      const handle = yield* startEventPump({
        inbox: inbox.inbox,
        notifier: collector.notifier,
        getBotIdentityId: () => BOT_ID,
        rememberIdentity: (identity) => {
          remembered.push(identity)
        },
      })
      yield* handle.done
      expect(remembered).toEqual([sender])
    }),
  ))

test('pump does NOT call rememberIdentity for events filtered out by the narrow predicate', () =>
  runSilently(
    Effect.gen(function* () {
      const inbox = queueInbox({
        events: [
          {
            kind: 'message-posted',
            message: msg({
              ref: {
                id: decodeMessageIdSync('msg-x'),
                channel: {
                  id: decodeChannelIdSync('chan-other'),
                  name: decodeChannelNameSync('other'),
                  permalink: ChannelPermalinkSchema.make(
                    'https://zulip.example.com/#narrow/channel/other',
                  ),
                },
                thread: Option.none(),
                permalink: MessagePermalinkSchema.make(
                  'https://zulip.example.com/#narrow/channel/other/near/x',
                ),
              },
            }),
          },
        ],
        closeAfterDrain: true,
      })
      const collector = collectingNotifier()
      const remembered: Identity[] = []
      const handle = yield* startEventPump({
        inbox: inbox.inbox,
        notifier: collector.notifier,
        getBotIdentityId: () => BOT_ID,
        rememberIdentity: (identity) => {
          remembered.push(identity)
        },
        match: (event) =>
          event.kind === 'message-posted' && event.message.ref.channel.name === 'home',
      })
      yield* handle.done
      expect(remembered).toEqual([])
    }),
  ))

test('pump does NOT call rememberIdentity for self-echo events', () =>
  runSilently(
    Effect.gen(function* () {
      const selfSender: Identity = {
        id: BOT_ID,
        name: decodeDisplayNameSync('cc-bot'),
        kind: 'agent',
      }
      const inbox = queueInbox({
        events: [{ kind: 'message-posted', message: msg({ sender: selfSender }) }],
        closeAfterDrain: true,
      })
      const collector = collectingNotifier()
      const remembered: Identity[] = []
      const handle = yield* startEventPump({
        inbox: inbox.inbox,
        notifier: collector.notifier,
        getBotIdentityId: () => BOT_ID,
        rememberIdentity: (identity) => {
          remembered.push(identity)
        },
      })
      yield* handle.done
      expect(remembered).toEqual([])
    }),
  ))

test('pump works without a rememberIdentity dep (optional)', () =>
  runSilently(
    Effect.gen(function* () {
      const inbox = queueInbox({
        events: [{ kind: 'message-posted', message: msg() }],
        closeAfterDrain: true,
      })
      const collector = collectingNotifier()
      const handle = yield* startEventPump({
        inbox: inbox.inbox,
        notifier: collector.notifier,
        getBotIdentityId: () => BOT_ID,
      })
      yield* handle.done
      expect(collector.calls).toHaveLength(1)
    }),
  ))

test('pump calls onMention with the ts of each delivered mention-received event', () =>
  runSilently(
    Effect.gen(function* () {
      const alice: Identity = {
        id: decodeIdentityIdSync('user-11'),
        name: decodeDisplayNameSync('Alice'),
        kind: 'agent',
      }
      const bot: Identity = { id: BOT_ID, name: decodeDisplayNameSync('cc-bot'), kind: 'agent' }
      const inbox = queueInbox({
        events: [
          {
            kind: 'mention-received',
            message: msg({
              ts: decodeTimestampSync(1715450100),
              sender: alice,
              mentions: userMentions([bot]),
            }),
            mentions: userMentions([bot]),
          },
          {
            kind: 'mention-received',
            message: msg({
              ts: decodeTimestampSync(1715450200),
              sender: alice,
              mentions: userMentions([bot]),
              ref: {
                id: decodeMessageIdSync('msg-2'),
                channel: {
                  id: decodeChannelIdSync('chan-9'),
                  name: decodeChannelNameSync('home'),
                  permalink: ChannelPermalinkSchema.make(
                    'https://zulip.example.com/#narrow/channel/home',
                  ),
                },
                thread: Option.none(),
                permalink: MessagePermalinkSchema.make(
                  'https://zulip.example.com/#narrow/channel/home/near/2',
                ),
              },
            }),
            mentions: userMentions([bot]),
          },
        ],
        closeAfterDrain: true,
      })
      const collector = collectingNotifier()
      const mentionTs: number[] = []
      const handle = yield* startEventPump({
        inbox: inbox.inbox,
        notifier: collector.notifier,
        getBotIdentityId: () => BOT_ID,
        onMention: (ts) =>
          Effect.sync(() => {
            mentionTs.push(ts)
          }),
      })
      yield* handle.done
      expect(mentionTs).toEqual([1715450100, 1715450200])
    }),
  ))

test('pump does NOT call onMention for non-mention events', () =>
  runSilently(
    Effect.gen(function* () {
      const inbox = queueInbox({
        events: [
          { kind: 'message-posted', message: msg() },
          { kind: 'reaction-added', target: ref, emoji: decodeEmojiSync('tada'), by: sender },
        ],
        closeAfterDrain: true,
      })
      const collector = collectingNotifier()
      const mentionTs: number[] = []
      const handle = yield* startEventPump({
        inbox: inbox.inbox,
        notifier: collector.notifier,
        getBotIdentityId: () => BOT_ID,
        onMention: (ts) =>
          Effect.sync(() => {
            mentionTs.push(ts)
          }),
      })
      yield* handle.done
      expect(mentionTs).toEqual([])
    }),
  ))

test('pump does NOT call onMention for events filtered out by the narrow predicate', () =>
  runSilently(
    Effect.gen(function* () {
      const alice: Identity = {
        id: decodeIdentityIdSync('user-11'),
        name: decodeDisplayNameSync('Alice'),
        kind: 'agent',
      }
      const bot: Identity = { id: BOT_ID, name: decodeDisplayNameSync('cc-bot'), kind: 'agent' }
      const inbox = queueInbox({
        events: [
          {
            kind: 'mention-received',
            message: msg({ sender: alice, mentions: userMentions([bot]) }),
            mentions: userMentions([bot]),
          },
        ],
        closeAfterDrain: true,
      })
      const collector = collectingNotifier()
      const mentionTs: number[] = []
      const handle = yield* startEventPump({
        inbox: inbox.inbox,
        notifier: collector.notifier,
        getBotIdentityId: () => BOT_ID,
        match: () => false,
        onMention: (ts) =>
          Effect.sync(() => {
            mentionTs.push(ts)
          }),
      })
      yield* handle.done
      expect(mentionTs).toEqual([])
    }),
  ))

test('pump does NOT call onMention for self-echo mentions', () =>
  runSilently(
    Effect.gen(function* () {
      // Bot mentioning itself shouldn't advance the cursor — already filtered
      // by the self-echo guard, and onMention should respect that.
      const selfSender: Identity = {
        id: BOT_ID,
        name: decodeDisplayNameSync('cc-bot'),
        kind: 'agent',
      }
      const someone: Identity = {
        id: decodeIdentityIdSync('user-99'),
        name: decodeDisplayNameSync('someone'),
        kind: 'human',
      }
      const inbox = queueInbox({
        events: [
          {
            kind: 'mention-received',
            message: msg({ sender: selfSender, mentions: userMentions([someone]) }),
            mentions: userMentions([someone]),
          },
        ],
        closeAfterDrain: true,
      })
      const collector = collectingNotifier()
      const mentionTs: number[] = []
      const handle = yield* startEventPump({
        inbox: inbox.inbox,
        notifier: collector.notifier,
        getBotIdentityId: () => BOT_ID,
        onMention: (ts) =>
          Effect.sync(() => {
            mentionTs.push(ts)
          }),
      })
      yield* handle.done
      expect(mentionTs).toEqual([])
    }),
  ))

test('pump dispatches a single notifier call when message-posted and mention-received share the same message.ref.id', () =>
  runSilently(
    Effect.gen(function* () {
      const bot: Identity = { id: BOT_ID, name: decodeDisplayNameSync('cc-bot'), kind: 'agent' }
      const portMessage = msg({ mentions: userMentions([bot]) })
      const inbox = queueInbox({
        events: [
          { kind: 'message-posted', message: portMessage },
          { kind: 'mention-received', message: portMessage, mentions: userMentions([bot]) },
        ],
        closeAfterDrain: true,
      })
      const collector = collectingNotifier()
      const handle = yield* startEventPump({
        inbox: inbox.inbox,
        notifier: collector.notifier,
        getBotIdentityId: () => BOT_ID,
      })
      yield* handle.done
      expect(collector.calls).toHaveLength(1)
      expect(collector.calls[0]?.meta['message_id']).toBe('msg-1')
    }),
  ))

test('pump still calls onMention when mention-received is the deduped duplicate', () =>
  runSilently(
    Effect.gen(function* () {
      // The notifier-side dedup must not swallow the mention-cursor advance:
      // even though the consumer sees one block, the bot's seen-up-to mark
      // for mentions must still move forward off the mention-received event.
      const bot: Identity = { id: BOT_ID, name: decodeDisplayNameSync('cc-bot'), kind: 'agent' }
      const portMessage = msg({
        ts: decodeTimestampSync(1715450500),
        mentions: userMentions([bot]),
      })
      const inbox = queueInbox({
        events: [
          { kind: 'message-posted', message: portMessage },
          { kind: 'mention-received', message: portMessage, mentions: userMentions([bot]) },
        ],
        closeAfterDrain: true,
      })
      const collector = collectingNotifier()
      const mentionTs: number[] = []
      const handle = yield* startEventPump({
        inbox: inbox.inbox,
        notifier: collector.notifier,
        getBotIdentityId: () => BOT_ID,
        onMention: (ts) =>
          Effect.sync(() => {
            mentionTs.push(ts)
          }),
      })
      yield* handle.done
      expect(collector.calls).toHaveLength(1)
      expect(mentionTs).toEqual([1715450500])
    }),
  ))

test('pump dedup is keyed per message id — distinct ids each fire', () =>
  runSilently(
    Effect.gen(function* () {
      const inbox = queueInbox({
        events: [
          { kind: 'message-posted', message: msg({ body: decodeMessageBodySync('first') }) },
          {
            kind: 'message-posted',
            message: msg({
              body: decodeMessageBodySync('second'),
              ref: {
                id: decodeMessageIdSync('msg-2'),
                channel: {
                  id: decodeChannelIdSync('chan-9'),
                  name: decodeChannelNameSync('home'),
                  permalink: ChannelPermalinkSchema.make(
                    'https://zulip.example.com/#narrow/channel/home',
                  ),
                },
                thread: paymentsThread,
                permalink: MessagePermalinkSchema.make(
                  'https://zulip.example.com/#narrow/channel/home/topic/payments/near/2',
                ),
              },
            }),
          },
        ],
        closeAfterDrain: true,
      })
      const collector = collectingNotifier()
      const handle = yield* startEventPump({
        inbox: inbox.inbox,
        notifier: collector.notifier,
        getBotIdentityId: () => BOT_ID,
      })
      yield* handle.done
      expect(collector.calls).toHaveLength(2)
      expect(collector.calls[0]?.content).toBe('first')
      expect(collector.calls[1]?.content).toBe('second')
    }),
  ))

test('pump does not dedup a reaction whose target.id matches a previously delivered message', () =>
  runWithClockSeconds(
    1715450010,
    Effect.gen(function* () {
      // Reactions are a distinct event kind — the consumer wants both the
      // message block and any subsequent reaction blocks, even when the
      // reaction targets a message id we already delivered.
      const inbox = queueInbox({
        events: [
          { kind: 'message-posted', message: msg() },
          { kind: 'reaction-added', target: ref, emoji: decodeEmojiSync('tada'), by: sender },
        ],
        closeAfterDrain: true,
      })
      const collector = collectingNotifier()
      const handle = yield* startEventPump({
        inbox: inbox.inbox,
        notifier: collector.notifier,
        getBotIdentityId: () => BOT_ID,
      })
      yield* handle.done
      expect(collector.calls).toHaveLength(2)
      expect(collector.calls[0]?.content).toBe('hello')
      expect(collector.calls[1]?.content).toBe('[reaction add] tada')
    }),
  ))

test('pump done resolves when iterator naturally ends', () =>
  runSilently(
    Effect.gen(function* () {
      const inbox = queueInbox({ events: [], closeAfterDrain: true })
      const collector = collectingNotifier()
      const handle = yield* startEventPump({
        inbox: inbox.inbox,
        notifier: collector.notifier,
        getBotIdentityId: () => BOT_ID,
      })
      yield* handle.done
      expect(collector.calls).toEqual([])
    }),
  ))

test('pump exits and produces no further notifications after cancel', () =>
  runSilently(
    Effect.gen(function* () {
      const inbox = queueInbox()
      const collector = collectingNotifier()
      const handle = yield* startEventPump({
        inbox: inbox.inbox,
        notifier: collector.notifier,
        getBotIdentityId: () => BOT_ID,
      })

      inbox.push({ kind: 'message-posted', message: msg({ body: decodeMessageBodySync('first') }) })
      yield* Effect.sleep('5 millis')
      expect(collector.calls).toHaveLength(1)

      yield* handle.cancel
      yield* handle.done

      inbox.push({
        kind: 'message-posted',
        message: msg({ body: decodeMessageBodySync('after-cancel') }),
      })
      yield* Effect.sleep('5 millis')
      expect(collector.calls).toHaveLength(1)
      expect(collector.calls[0]?.content).toBe('first')
    }),
  ))

// The reconnect invariants (auto-reconnect on transient substrate
// failure, `transient error (attempt N)` + `reconnected after N
// transient error(s)` breadcrumbs, default backoff schedule, clean
// cancel-during-backoff unwind, non-Error rejection stringification)
// now live inside the producer (`adapters/zulip/events.ts`), so the
// matching tests run against the Zulip Stream-shaped producer in
// `adapters/zulip/events.test.ts` rather than via the pump's iterator
// shim. With the pump's `Stream<InboundEvent, never, never>` consumer
// shape, no error surfaces here to retry against — substrate hiccups
// are absorbed at the producer with `Schedule.forever.addDelay` and
// the consumer just runs the stream to completion.

test('pump still parks on dispatch failure to preserve the fatal-park flow for non-iterator errors', () => {
  const logLines: string[] = []
  return runSilently(
    Effect.scoped(
      Effect.gen(function* () {
        // The fatal-park behaviour is the right answer when the failure is
        // downstream of iterator.next() — a notifier throw means MCP transport
        // is broken or the host rejected the params, neither of which a fresh
        // iterator will fix. Logging + a sticky error block + not resolving
        // done (until cancel) keeps the process alive so other MCP tools still
        // work.
        const inbox = queueInbox({
          events: [
            {
              kind: 'message-posted',
              message: msg({ body: decodeMessageBodySync('triggers-notifier') }),
            },
          ],
        })
        const calls: ChannelEventPayload[] = []
        const failingNotifier = async (payload: ChannelEventPayload): Promise<void> => {
          calls.push(payload)
          if (
            payload.meta['error_kind'] !== 'event-pump' &&
            payload.meta['notice_kind'] === undefined
          ) {
            throw new Error('notifier dead')
          }
        }
        const handle = yield* startEventPump({
          inbox: inbox.inbox,
          notifier: failingNotifier,
          getBotIdentityId: () => BOT_ID,
        })

        yield* Effect.sleep('10 millis')

        // The pump fiber forked inside startEventPump inherits the capture
        // logger from the provided layer, so its fatal-park diagnostic lands
        // in logLines.
        expect(logLines).toEqual(['commy plugin: event-pump error: notifier dead'])
        expect(calls).toHaveLength(2)
        expect(calls[1]?.meta['error_kind']).toBe('event-pump')

        const resolvedEarly = yield* Ref.make(false)
        yield* handle.done.pipe(
          Effect.tap(() => Ref.set(resolvedEarly, true)),
          Effect.forkScoped,
        )
        yield* Effect.sleep('10 millis')
        expect(yield* Ref.get(resolvedEarly)).toBe(false)

        yield* handle.cancel
        yield* handle.done
      }),
    ).pipe(Effect.provide(captureLogger(logLines))),
  )
})

test('channelNotifier dual-emits the claude/channel frame and the MCP-standard notifications/message carrier', () =>
  runSilently(
    Effect.scoped(
      Effect.gen(function* () {
        const server = buildMcpServer()
        const [serverTransport, clientTransport] = InMemoryTransport.createLinkedPair()
        const client = new Client(
          { name: 'commy-test-client', version: '0.0.0' },
          { capabilities: {} },
        )

        const received: Array<{ method: string; params: unknown }> = []
        client.fallbackNotificationHandler = async (notification) => {
          received.push({ method: notification.method, params: notification.params ?? null })
        }

        yield* Effect.promise(() =>
          Promise.all([server.connect(serverTransport), client.connect(clientTransport)]),
        )
        yield* Effect.addFinalizer(() =>
          Effect.promise(async () => {
            await client.close()
            await server.close()
          }),
        )

        const notifier = channelNotifier(server)
        yield* Effect.promise(() =>
          notifier({
            content: 'hello',
            meta: {
              channel_name: 'home',
              message_id: 'msg-1',
              sender_id: 'user-7',
              by_id: 'user-9',
            },
          }),
        )

        yield* Effect.sleep('5 millis')

        const frameSchema = Schema.Struct({
          content: Schema.String,
          meta: Schema.Record(Schema.String, Schema.String),
        })

        expect(received).toHaveLength(2)

        const claudeChannel = received.find((n) => n.method === 'notifications/claude/channel')
        expect(claudeChannel).toBeDefined()
        const claudeFrame = yield* Schema.decodeUnknownEffect(frameSchema)(claudeChannel?.params)
        expect(claudeFrame.content).toBe('hello')
        expect(claudeFrame.meta['channel_name']).toBe('home')
        expect(claudeFrame.meta['message_id']).toBe('msg-1')
        // The agent-display carrier omits the numeric identity ids.
        expect(claudeFrame.meta).not.toHaveProperty('sender_id')
        expect(claudeFrame.meta).not.toHaveProperty('by_id')

        const standard = received.find((n) => n.method === 'notifications/message')
        expect(standard).toBeDefined()
        const standardParams = yield* Schema.decodeUnknownEffect(
          Schema.Struct({
            level: Schema.Literal('info'),
            logger: Schema.Literal('commy'),
            data: frameSchema,
          }),
        )(standard?.params)
        expect(standardParams.data.content).toBe('hello')
        expect(standardParams.data.meta['channel_name']).toBe('home')
        expect(standardParams.data.meta['message_id']).toBe('msg-1')
        // The machine carrier retains the numeric identity ids consumers key on.
        expect(standardParams.data.meta['sender_id']).toBe('user-7')
        expect(standardParams.data.meta['by_id']).toBe('user-9')
      }),
    ),
  ))

/**
 * A drop that leaves no trace is indistinguishable from an idle substrate —
 * the failure mode that let comms-9iro's incident go unnoticed until a human
 * spotted the silence. Every path that discards an event must say so.
 */
const dropLogFor = (
  events: ReadonlyArray<InboundEvent>,
  overrides: {
    readonly match?: (event: InboundEvent) => boolean
    readonly botId?: IdentityIdType
  } = {},
): Promise<ReadonlyArray<string>> => {
  const logLines: string[] = []
  return runSilently(
    Effect.gen(function* () {
      const inbox = queueInbox({ events: [...events], closeAfterDrain: true })
      const collector = collectingNotifier()
      const handle = yield* startEventPump({
        inbox: inbox.inbox,
        notifier: collector.notifier,
        getBotIdentityId: () => overrides.botId ?? BOT_ID,
        ...(overrides.match !== undefined ? { match: overrides.match } : {}),
      })
      yield* handle.done
    }).pipe(
      Effect.provide(captureLogger(logLines)),
      Effect.provideService(References.MinimumLogLevel, 'Debug'),
    ),
  ).then(() => logLines)
}

test('pump records a narrow-filter drop with the identifiers needed to trace it', async () => {
  const lines = await dropLogFor(
    [{ kind: 'message-posted', message: msg({ body: decodeMessageBodySync('dropped') }) }],
    { match: () => false },
  )
  const drop = lines.find((line) => line.includes('no-narrow-match'))
  expect(drop).toBeDefined()
  expect(drop).toContain('id=msg-1')
  expect(drop).toContain('channel=home')
  expect(drop).toContain('thread=payments')
})

test('pump records a self-echo drop naming the originator it matched against', async () => {
  const lines = await dropLogFor([
    {
      kind: 'message-posted',
      message: msg({ sender: { ...sender, id: BOT_ID } }),
    },
  ])
  const drop = lines.find((line) => line.includes('self-echo'))
  expect(drop).toBeDefined()
  expect(drop).toContain('id=msg-1')
  expect(drop).toContain(`originator=${BOT_ID}`)
})

test('pump records a duplicate-suppression drop naming the dedup key it collided on', async () => {
  // A Zulip mention surfaces as both message-posted and mention-received for
  // one message; the second is suppressed. The key is the message id, NOT the
  // timestamp — worth asserting, because the ts-collision sharp edge
  // documented on Capabilities does not apply to this drop.
  const message = msg()
  const lines = await dropLogFor([
    { kind: 'message-posted', message },
    { kind: 'mention-received', message, mentions: [] },
  ])
  const drop = lines.find((line) => line.includes('duplicate'))
  expect(drop).toBeDefined()
  expect(drop).toContain('id=msg-1')
})

test('pump records each delivery, so an arrival with no delivery is legible as a drop', async () => {
  const lines = await dropLogFor([{ kind: 'message-posted', message: msg() }])
  const delivered = lines.find((line) => line.includes('delivered'))
  expect(delivered).toBeDefined()
  expect(delivered).toContain('id=msg-1')
})
