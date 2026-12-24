/**
 * Zulip events queue ↔ AgentComms `MessageInbox.events()` mapping.
 *
 * Zulip exposes a long-polling events queue: register once via
 * `POST /register`, then chain `GET /events?queue_id=…&last_event_id=…`
 * round-trips, advancing `last_event_id` from each response. Every poll
 * holds for ~50s before Zulip heartbeats, and the next poll must re-issue
 * immediately.
 *
 * The returned Stream owns the long-poll loop as a Schedule-driven
 * unfold. When the consumer interrupts the fiber, the in-flight HTTP
 * request unwinds via effect/http's HttpClient — no manual abort
 * plumbing is needed because every layer is Effect-native.
 */

import { messageOf } from '@commy/core/messageOf'
import type {
  EventQueueCursor,
  Identity,
  InboundEvent,
  InboxError,
  MessageId,
  MessageRef,
  RealmSettings,
  Timestamp,
  UnboundEphemeralSession,
} from '@commy/core/ports'
import {
  decodeChannelId,
  decodeChannelName,
  decodeDisplayName,
  decodeEmoji,
  decodeIdentityId,
  decodeMessageBody,
  decodeMessageId,
  decodeThreadName,
  decodeTimestamp,
  mentionsIdentity,
  NonNegativeFiniteSchema,
} from '@commy/core/ports'
import {
  Array as Arr,
  Clock,
  Data,
  Duration,
  Effect,
  Equal,
  Fiber,
  Filter,
  HashSet,
  Option,
  Ref,
  Result,
  Schedule,
  Schema,
  Stream,
} from 'effect'
import {
  awaitEvents,
  type QueuedRenderings,
  registerQueue,
  registerRenderingQueue,
  takeRenderings,
} from './event-queue.ts'
import {
  isQueueGone,
  isTransientZulipError,
  noneWhenNoSuchMessage,
  ZulipApiError,
  type ZulipHttp,
} from './http.ts'
import { afterUserChange, type UsersById } from './live-directory.ts'
import { buildMessageRef } from './permalink.ts'
import { type RenderedContentLookup, renderedContentPerMessage } from './rendered-content.ts'
import { mentionsOfMessage } from './rendered-mentions.ts'
import { splitTopic } from './resolved-topic.ts'

export interface DirectoryLookup {
  readonly byId: UsersById
  /**
   * This directory extended with whichever of `userIds` it lacks and the realm
   * holds. The full user list it was built from can lag the realm.
   */
  readonly cover: (
    userIds: ReadonlyArray<number>,
  ) => Effect.Effect<DirectoryLookup, ZulipApiError | Schema.SchemaError>
}

/**
 * The users a running seat knows of. It looks up nobody they lack, because
 * every seat that heard the event would make the same lookup on the one
 * credential they share. What the event says of such a user stands instead.
 */
const directoryOfUsers = (byId: UsersById): DirectoryLookup => {
  const directory: DirectoryLookup = { byId, cover: () => Effect.succeed(directory) }
  return directory
}

/**
 * LRU cache of MessageRefs keyed by Zulip message id. Reaction events
 * on Zulip's queue carry `message_id` but not stream/topic context —
 * resolving an `InboundEvent.target: MessageRef` therefore needs a
 * lookup. The adapter populates this cache as `message-posted` events
 * flow through `events()`, so subsequent reaction events on those same
 * messages resolve in O(1) without an extra round-trip. On a miss the
 * iterator falls back to `GET /messages/{id}` and write-throughs the result,
 * so reactions on messages the iterator never observed still resolve at the
 * cost of one extra GET per first-time miss.
 */
export interface MessageRefCache {
  set(id: string, ref: MessageRef): void
  get(id: string): Option.Option<MessageRef>
}

export const createMessageRefCache = (maxSize = 10_000): MessageRefCache => {
  const map = new Map<string, MessageRef>()
  return {
    set(id, ref) {
      if (map.has(id)) map.delete(id)
      map.set(id, ref)
      if (map.size > maxSize) {
        const oldest = map.keys().next().value
        if (oldest !== undefined) map.delete(oldest)
      }
    },
    get(id) {
      const ref = map.get(id)
      if (ref !== undefined) {
        map.delete(id)
        map.set(id, ref)
      }
      return Option.fromNullishOr(ref)
    },
  }
}

/**
 * Monotonic watermark of the latest live message timestamp the producer
 * has dispatched. Lifted out of the producer's closure so a fresh
 * Stream subscription created by an upstream retry inherits the
 * previous run's anchor — without it, the first
 * BAD_EVENT_QUEUE_ID after reconnect would skip the gap-replay,
 * which is exactly when the replay matters most. Owned by
 * the adapter alongside `MessageRefCache` so its state survives across
 * `events()` calls; `advance` is monotonic so out-of-order timestamps
 * don't roll the watermark backwards.
 */
export interface WatermarkStore {
  get(): Effect.Effect<Option.Option<Timestamp>>
  advance(ts: Timestamp): Effect.Effect<void>
}

export const createWatermarkStore = (): Effect.Effect<WatermarkStore> =>
  Ref.make(Option.none<Timestamp>()).pipe(
    Effect.map((ref) => ({
      get: () => Ref.get(ref),
      advance: (next: Timestamp) =>
        Ref.update(
          ref,
          Option.match({
            onNone: () => Option.some(next),
            onSome: (prev) => (next > prev ? Option.some(next) : Option.some(prev)),
          }),
        ),
    })),
  )

export interface EventsConfig {
  /**
   * Minter-credentialled client for the one read this producer cannot avoid: a
   * rendering its queue has lost. Every seat reads through this one
   * rate-limited credential, so whatever a seat reads for each event is
   * multiplied by the seats listening. Take it from the queue instead wherever
   * the queue carries it.
   */
  readonly http: ZulipHttp
  /**
   * The seat's own client, for the calls that touch THE QUEUES THEMSELVES —
   * `GET /events` and the re-register after a dead queue — and for looking up
   * a message the seat has not seen when someone reacts to it. An event queue
   * is a capability handle bound to its owner: Zulip refuses a poll from
   * anyone else (`zerver/tornado/event_queue.py` `access_client_descriptor`
   * raises `BadEventQueueIdError` when the caller is not the queue's user), so
   * this must be the same principal the queue was registered under.
   *
   * A PASSIVE read of the existing binding, not the bind seam. Polling a queue
   * you already own is not a declaration that the realm is about to hold state
   * — the declaration happened at `subscribe`, which bound. Reading through the
   * binding that registration established keeps this off the mint path
   * entirely, which is what lets it run on the pump's own fiber where no
   * tool-call session context exists.
   *
   * Omit for a standalone producer with no seat behind it: {@link http} is used
   * for these calls too, which is the pre-seat-ownership behaviour.
   */
  readonly queueHttp?: Effect.Effect<
    Pick<ZulipHttp, 'get' | 'post' | 'delete'>,
    UnboundEphemeralSession
  >
  /**
   * Human-facing realm origin for narrow permalinks. The adapter
   * resolves it once from its config (public host when a Host-header override
   * is set) and hands it down so every inbound ref carries a clickable URL.
   */
  readonly permalinkBase: string
  /**
   * Read the realm's user directory. Called once for each queue the producer
   * takes up. From there the queue's own `realm_user` events keep it current.
   */
  readonly resolveDirectory: () => Effect.Effect<
    DirectoryLookup,
    ZulipApiError | Schema.SchemaError
  >
  /**
   * Live read of the owning inbox's registered queue, consulted at the
   * top of every unfold step.
   *
   * An inbox that had no queue when the producer started registers one on
   * its first `subscribe()`. Without this read the running producer never
   * learns of it and goes on polling the queue it self-registered, so the
   * two drift apart for the rest of the process. Re-reading here lets the
   * next poll adopt the inbox's queue by itself.
   *
   * Adoption is on *change*, not on difference. The unfold carries the
   * queue id it last observed here, and only a registration that differs
   * from that one displaces the queue the producer is polling. A plain
   * "differs from mine" test would clobber a resumed persisted queue with
   * the register-time one on the very first poll, since `initialQueue`
   * deliberately prefers the persisted queue over the registration.
   *
   * Omit for a standalone producer with no inbox behind it: `initialQueue`
   * then holds for the life of the stream, as before.
   */
  readonly currentRegistration?: Effect.Effect<Option.Option<EventQueueCursor>>
  /**
   * Identity of the bot bound to this inbox. When provided,
   * `mention-received` is synthesised whenever the bound identity
   * appears in a message's extracted mentions — regardless of the
   * raw `flags.mentioned` (which Zulip keys to the events queue
   * owner, not the mentioned user). Omit pre-bind: no
   * `mention-received` events will be emitted until acquired.
   */
  readonly boundIdentity?: Identity
  /**
   * Pre-registered events queue. When supplied, the producer skips
   * its own `POST /register` round-trip and resumes from this state
   * — used by the adapter to satisfy `subscribe()`'s readiness
   * contract (register at subscribe-time, hand the resulting queue
   * to the first `events()` call). Omit to fall back to the lazy
   * register-on-first-poll path, which is fine for consumers
   * that call `events()` without a preceding `subscribe()`.
   */
  readonly initialQueue?: EventQueueCursor
  /**
   * Shared cache for resolving reaction events' target MessageRef.
   * Lives at the adapter so its state survives across producer
   * instances. Omit to disable reaction event emission — reactions
   * are dropped silently when the cache is absent.
   */
  readonly messageRefCache?: MessageRefCache
  /**
   * Shared monotonic watermark for the gap-replay anchor.
   * When supplied, the producer reads its initial value on the first
   * BAD_EVENT_QUEUE_ID and advances it as live messages dispatch.
   * Wiring this at the adapter lets a fresh Stream subscription
   * created by upstream auto-reconnect pick up the
   * previous run's watermark — the BAD_EVENT_QUEUE_ID gap-replay
   * then fires on the new subscription's first poll
   * instead of skipping it. Omit to fall back to per-run watermark
   * semantics: each Stream subscription builds its own anchor, and a
   * fresh subscription's first BAD_EVENT_QUEUE_ID can't replay
   * because it has no live message yet.
   */
  readonly watermarkStore?: WatermarkStore
  /**
   * Gap-replay callback invoked on BAD_EVENT_QUEUE_ID recovery
   * When set, the producer calls `replay(lastSeenTs)`
   * once it has registered a fresh events queue, flags each returned
   * event with `replayed: true`, and emits them into the live stream
   * so the consumer sees messages posted during the dead window. A read the
   * realm may yet serve is tried again on {@link catchUpRetrySchedule}. Live
   * events wait for it no longer than {@link HOLD_LIVE_FOR}.
   * Omit to fall back to silent-reconnect behaviour (messages
   * during the gap are lost). The callback is also skipped on the
   * first BAD_EVENT_QUEUE_ID before any live message has surfaced —
   * there is no watermark to anchor the replay window in that case.
   */
  readonly replay?: (since: Timestamp) => Effect.Effect<ReadonlyArray<InboundEvent>, InboxError>
  /**
   * Idle timeout (seconds) sent as `idle_queue_timeout` on the producer's
   * own `POST /register` (the lazy / re-register-after-BAD_EVENT_QUEUE_ID
   * path). Omit to register with no explicit timeout — the eager
   * adapter-side register carries its own copy of this for the
   * subscribe-time queue.
   */
  readonly queueIdleTimeoutSecs?: number
  /**
   * Best-effort hook fired with the freshly registered queue whenever the
   * producer registers one itself (lazy first poll or re-register after a
   * dead queue). The adapter persists the cursor to the
   * per-session queue-state store so a long-idle resume can recover it.
   * Total by contract (`Effect<void>` — never fails); the persistence
   * discipline (session gate, swallow, non-blocking) lives in the closure.
   */
  readonly onQueueRegister?: (queue: EventQueueCursor) => Effect.Effect<void>
  /**
   * Best-effort hook fired with the new cursor whenever a poll pulls it
   * forward. The adapter advances the persisted cursor (monotonic) so a resume
   * replays only what was missed. Fired from the producer because only the
   * `step` sees how far a poll reached — the pump never does. Total by contract
   * (`Effect<void>`); monotonicity and swallowing live in the closure.
   */
  readonly onQueueAdvance?: (cursor: EventQueueCursor) => Effect.Effect<void>
  /**
   * One-shot hook reporting the outcome of the FIRST poll: `true` when it
   * succeeds, `false` when it hits `BAD_EVENT_QUEUE_ID`. The adapter wires this
   * only on a genuine resume (an `initialQueue` sourced from persisted
   * queue-state), so `true` means "the surviving queue replayed the downtime
   * backlog natively" and `false` means "the persisted queue was dead — the
   * seat must fall back to history catch-up". Fired at most once; a later
   * mid-life `BAD_EVENT_QUEUE_ID` never re-reports. Total by contract
   * (`Effect<void>`); the rendezvous (a shared `Deferred`, first write wins)
   * lives in the closure.
   */
  readonly onResumeOutcome?: (queueReplayed: boolean) => Effect.Effect<void>
  /**
   * Best-effort hook fired when a `realm` event reports a change to a
   * realm-wide setting the consumer's capability surface depends on. The
   * adapter republishes it on `MessageInbox.settingsChanges` so the MCP
   * server can re-drive its tool list; the signal deliberately never joins
   * the `InboundEvent` stream (see `RealmSettings` in core/ports). Total by
   * contract (`Effect<void>` — never fails); fan-out lives in the closure.
   */
  readonly onRealmSettings?: (settings: RealmSettings) => Effect.Effect<void>
}

// The rest of an event's keys ride along: each event type reads its own
// payload (`message`, `op`, ...) off the envelope downstream.
const eventEnvelopeSchema = Schema.StructWithRest(
  Schema.Struct({
    id: Schema.Int,
    type: Schema.String,
  }),
  [Schema.Record(Schema.String, Schema.Unknown)],
)
const decodeEventEnvelope = Schema.decodeUnknownResult(eventEnvelopeSchema)

export const zulipMessageContentSchema = Schema.Struct({
  id: Schema.Int,
  sender_id: Schema.Int,
  sender_full_name: Schema.String,
  stream_id: Schema.Int,
  display_recipient: Schema.String,
  subject: Schema.NonEmptyString,
  content: Schema.String,
  timestamp: NonNegativeFiniteSchema,
})
const decodeZulipMessageContent = Schema.decodeUnknownEffect(zulipMessageContentSchema)

export type ParsedZulipMessage = typeof zulipMessageContentSchema.Type

/**
 * Zulip reports `allow_message_editing` in a shape of its own, not as the
 * `realm`/`update` + top-level `value` most settings use. It is special-cased
 * alongside `message_content_edit_limit_seconds` into `op: 'update_dict'`
 * with the value nested under `data` (zerver/actions/realm_settings.py, the
 * `message_edit_settings` branch; typed as `EventRealmUpdateDict` in
 * zerver/lib/event_types.py). Clients then store it as
 * `state['realm_' + key]` (zerver/lib/events.py), which is why the same value
 * arrives from `POST /register` spelled `realm_allow_message_editing` — the
 * field `editingAvailable` samples at boot.
 *
 * `data` carries whichever settings moved, so a realm event for an unrelated
 * setting parses fine and yields `undefined` here rather than failing.
 */
const zulipRealmEditingEventSchema = Schema.Struct({
  op: Schema.Literal('update_dict'),
  data: Schema.Struct({
    allow_message_editing: Schema.optional(Schema.Boolean),
  }),
})

const decodeZulipRealmEditingEvent = Schema.decodeUnknownResult(zulipRealmEditingEventSchema)

const zulipReactionEventSchema = Schema.Struct({
  id: Schema.Int,
  type: Schema.Literal('reaction'),
  op: Schema.Literals(['add', 'remove']),
  user_id: Schema.Int,
  message_id: Schema.Int,
  emoji_name: Schema.String,
})
const decodeZulipReactionEvent = Schema.decodeUnknownResult(zulipReactionEventSchema)

export type ParsedZulipReactionEvent = typeof zulipReactionEventSchema.Type

const decodeMessageRef = (
  message: ParsedZulipMessage,
  base: string,
): Effect.Effect<MessageRef, Schema.SchemaError> =>
  Effect.gen(function* () {
    const id = yield* decodeMessageId(String(message.id))
    const channelId = yield* decodeChannelId(String(message.stream_id))
    const channelName = yield* decodeChannelName(message.display_recipient)
    // A resolved topic arrives ✔-prefixed; split the marker off so the port
    // sees a clean name and the resolution surfaces as ObservedThread.resolved.
    const { name, resolved } = splitTopic(message.subject)
    const threadName = yield* decodeThreadName(name)
    return buildMessageRef(
      base,
      id,
      { id: channelId, name: channelName },
      { name: threadName, resolved },
    )
  })

const decodeSenderIdentity = (
  message: ParsedZulipMessage,
  directory: DirectoryLookup,
): Effect.Effect<Identity, Schema.SchemaError> => {
  const cached = directory.byId.get(message.sender_id)
  if (cached !== undefined) return Effect.succeed(cached)
  return Effect.gen(function* () {
    const id = yield* decodeIdentityId(String(message.sender_id))
    const name = yield* decodeDisplayName(message.sender_full_name)
    return { id, name, kind: 'unknown' } satisfies Identity
  })
}

export const messageToInboundEvents = (
  message: ParsedZulipMessage,
  directory: DirectoryLookup,
  boundIdentity: Identity | undefined,
  base: string,
  renderedFor: RenderedContentLookup,
): Effect.Effect<ReadonlyArray<InboundEvent>, ZulipApiError | Schema.SchemaError> =>
  Effect.gen(function* () {
    const covered = yield* directory.cover([message.sender_id])
    const sender = yield* decodeSenderIdentity(message, covered)
    const ref = yield* decodeMessageRef(message, base)
    const body = yield* decodeMessageBody(message.content)
    const ts = yield* decodeTimestamp(message.timestamp)
    const portMessage = {
      ref,
      sender,
      body,
      ts,
      mentions: yield* mentionsOfMessage(renderedFor, message, (userIds) =>
        covered
          .cover(userIds)
          .pipe(Effect.map(({ byId }) => ({ byUserId: (userId: number) => byId.get(userId) }))),
      ),
      // Reactions arrive as separate `reaction` events. A freshly-posted
      // message carries no reaction state — anything that exists already
      // (via history reads) surfaces through the HistoryReader path.
      reactions: [],
    }
    const out: InboundEvent[] = [{ kind: 'message-posted', message: portMessage }]
    // Not from Zulip's `flags.mentioned`, which answers for whoever asked. A
    // replay is read as the minter, so its flags are the minter's. A rendering
    // is a property of the message and reads the same for everyone.
    if (boundIdentity !== undefined && mentionsIdentity(portMessage.mentions, boundIdentity.id)) {
      out.push({
        kind: 'mention-received',
        message: portMessage,
        mentions: portMessage.mentions,
      })
    }
    return out
  })

/**
 * Positive channel-shape gate: a message event is in scope only when it
 * carries a numeric `stream_id`. DM-shaped events lack it and are skipped
 * before the strict body schema runs (a `Finite`, not `Int`, gate so a
 * float `stream_id` still reaches the strict decode and surfaces there).
 */
const channelShapeSchema = Schema.Struct({ stream_id: Schema.Finite })
const decodeChannelShape = Schema.decodeUnknownResult(channelShapeSchema)

/**
 * Parse a `message`-typed event envelope and produce zero or more
 * port-level `InboundEvent`s. Fails with `SchemaError` for malformed
 * channel messages — including brand-decode failures on the sender,
 * ref, body, or timestamp — so the producer can log+skip; succeeds with
 * `[]` for DM-shaped events that are out of scope for a
 * channel-rooted port. DM gating happens before the strict schema
 * because the events queue narrow on `/register` cannot exclude DMs
 * at source — Zulip's queue narrow path coerces input through
 * `NeverNegatedNarrowTerm` and explicitly drops `negated:true`
 * (zerver/lib/narrow_helpers.py; zerver/lib/narrow_predicate.py has the
 * outstanding TODO). The replay path uses `/messages`, which is on a
 * different narrow surface that does support negation, so it can filter
 * DMs at source. Here we gate on positive channel shape — anything
 * missing a numeric `stream_id` (DMs, plus any future non-channel event
 * variant) is silently dropped.
 */
export const mapMessageEvent = (
  raw: { readonly [key: string]: unknown },
  directory: DirectoryLookup,
  boundIdentity: Identity | undefined,
  base: string,
  renderedFor: RenderedContentLookup,
): Effect.Effect<ReadonlyArray<InboundEvent>, ZulipApiError | Schema.SchemaError> => {
  const message = raw['message']
  if (Result.isFailure(decodeChannelShape(message))) {
    return Effect.succeed([])
  }
  return decodeZulipMessageContent(message).pipe(
    Effect.flatMap((parsed) =>
      messageToInboundEvents(parsed, directory, boundIdentity, base, renderedFor),
    ),
  )
}

const reactionKind = (op: 'add' | 'remove'): 'reaction-added' | 'reaction-removed' =>
  op === 'add' ? 'reaction-added' : 'reaction-removed'

const decodeReactionIdentity = (
  reaction: ParsedZulipReactionEvent,
  directory: DirectoryLookup,
): Effect.Effect<Identity, Schema.SchemaError> => {
  const cached = directory.byId.get(reaction.user_id)
  if (cached !== undefined) return Effect.succeed(cached)
  return Effect.gen(function* () {
    const id = yield* decodeIdentityId(String(reaction.user_id))
    const name = yield* decodeDisplayName(`user-${reaction.user_id}`)
    return { id, name, kind: 'unknown' } satisfies Identity
  })
}

export const reactionToInboundEvent = (
  reaction: ParsedZulipReactionEvent,
  directory: DirectoryLookup,
  target: MessageRef,
): Effect.Effect<InboundEvent, ZulipApiError | Schema.SchemaError> =>
  Effect.gen(function* () {
    const by = yield* decodeReactionIdentity(reaction, yield* directory.cover([reaction.user_id]))
    const emoji = yield* decodeEmoji(reaction.emoji_name)
    return {
      kind: reactionKind(reaction.op),
      target,
      emoji,
      by,
    }
  })

/**
 * Zulip's server-side ceiling on `idle_queue_timeout` (`MAX_QUEUE_TIMEOUT_SECS`
 * — 7 days). A requested timeout is clamped to this at the config edge, so the
 * value `registerQueue` sends is already in range.
 */
export const MAX_QUEUE_TIMEOUT_SECS = 604800

const populateCacheFromInboundEvents = (
  cache: MessageRefCache,
  events: ReadonlyArray<InboundEvent>,
): void => {
  for (const ev of events) {
    if (ev.kind === 'message-posted') {
      cache.set(ev.message.ref.id, ev.message.ref)
    }
  }
}

const singleMessageResponseSchema = Schema.Struct({
  result: Schema.Literal('success'),
  message: zulipMessageContentSchema,
})

/**
 * Where a message lives, or None when the realm has no such message to show.
 *
 * Read by id, because `GET /messages` with no channel in its narrow finds only
 * messages the caller received.
 */
export const fetchMessageRef = (
  http: Pick<ZulipHttp, 'get'>,
  messageId: number,
  base: string,
): Effect.Effect<Option.Option<MessageRef>, ZulipApiError | Schema.SchemaError> =>
  http.get(`/messages/${messageId}`, singleMessageResponseSchema, { apply_markdown: false }).pipe(
    Effect.flatMap(({ message }) => decodeMessageRef(message, base)),
    noneWhenNoSuchMessage,
  )

const describeError = (err: unknown): string => messageOf(err)

const markReplayed = (events: ReadonlyArray<InboundEvent>): ReadonlyArray<InboundEvent> =>
  events.map((ev) => {
    if (ev.kind === 'message-posted' || ev.kind === 'mention-received') {
      return { ...ev, replayed: true }
    }
    return ev
  })

/**
 * Substrate-reconnect backoff: exponential from 1s, capped at 30s — the
 * delay sequence is 1s, 2s, 4s, 8s, 16s, 30s, 30s, ... `Schedule.min`
 * selects the shorter of the two schedules' delays, so
 * `min(exponential(1s), spaced(30s))` yields the cap. `Schedule.max` would
 * select the longer delay — a 30s floor — which is the wrong policy for
 * reconnect: it would stall every early retry behind a full 30s wait. The cap
 * keeps the bot responsive on transient blips while bounding the poll rate
 * during a prolonged outage.
 */
export const defaultRetrySchedule: Schedule.Schedule<Duration.Duration> = Schedule.min([
  Schedule.exponential(Duration.seconds(1)),
  Schedule.spaced(Duration.seconds(30)),
])

/**
 * How long to leave between tries at a catch-up read the realm refused.
 *
 * Every seat makes this read on the one shared account, and a try only fails
 * for its rate limit after waiting out a whole window. So the first wait gives
 * the account about a window clear of this seat, and later ones back off
 * further. The jitter parts seats that lost their queues together.
 */
export const catchUpRetrySchedule: Schedule.Schedule<Duration.Duration> = Schedule.min([
  Schedule.exponential(Duration.minutes(1)),
  Schedule.spaced(Duration.minutes(10)),
]).pipe(Schedule.jittered)

const mayYetBeServed = ({ cause }: InboxError): boolean =>
  cause instanceof ZulipApiError && (isTransientZulipError(cause) || cause.status >= 500)

/**
 * How long live events wait for a read on the shared account after a seat
 * takes up a new queue. The realm usually answers well within it, so the seat
 * hears what it missed before what came after. A read the realm holds back for
 * its rate limit carries on without holding up the seat.
 */
export const HOLD_LIVE_FOR: Duration.Duration = Duration.seconds(5)

/** How long a seat goes by the users it holds after it failed to read newer ones. */
const USERS_READ_SPACING = Duration.minutes(1)

/**
 * Bounded fallback for the resume verdict. On a resuming seat (`onResumeOutcome`
 * wired) the verdict normally rides the first poll — `true` on a live queue,
 * `false` on `BAD_EVENT_QUEUE_ID`. A first poll that never reaches either
 * terminal (a deterministic `SchemaError`, a non-`BAD_EVENT_QUEUE_ID` error, or a
 * wedged `429`) retries forever under {@link defaultRetrySchedule}, which would
 * leave the verdict latch pending and hang the seat's first `post`/`react`. This
 * timer guarantees the latch completes: after the bound, report `false` (no
 * resume → history catch-up). It is deliberately long enough that a healthy
 * resume-poll — which returns in well under a second — always wins the race and
 * reports the honest verdict first; the fallback only fires when the poll is
 * genuinely starved. The pump's own never-give-up retry is untouched.
 */
export const RESUME_VERDICT_FALLBACK: Duration.Duration = Duration.seconds(60)

/**
 * How long the producer waits before re-checking when the seat holds no
 * binding, and so owns no queue to poll.
 *
 * This is a re-check interval, not a timeout: the wait ends in another read of
 * the inbox's registration, so a seat that binds later is picked up rather than
 * written off. Long enough that an unbound seat costs nothing while it waits,
 * short enough that reception starts promptly once a `subscribe` binds.
 */
export const UNBOUND_IDLE_INTERVAL: Duration.Duration = Duration.seconds(5)

type EventEnvelope = typeof eventEnvelopeSchema.Type

const queuedMessageSchema = Schema.Struct({
  type: Schema.Literal('message'),
  message: Schema.Struct({ id: Schema.Int }),
})
const decodeQueuedMessage = Schema.decodeUnknownOption(queuedMessageSchema)

const messageIdsIn = (events: ReadonlyArray<unknown>): ReadonlySet<number> =>
  new Set(
    Arr.filterMap(events, Filter.fromPredicateOption(decodeQueuedMessage)).map((e) => e.message.id),
  )

/**
 * A message's rendering, from the seat's own queue. A message whose rendering
 * is not there was queued while the seat had no rendering queue, so it is read
 * from history. Waiting for it would hold up everything the seat hears, and
 * going without would report that the message mentions nobody.
 */
const renderedContentFrom = (queued: QueuedRenderings, http: ZulipHttp): RenderedContentLookup => {
  const readFromHistory = renderedContentPerMessage(http)
  return (messageId) =>
    Option.match(Option.fromNullishOr(queued.byMessageId.get(messageId)), {
      onSome: Effect.succeedSome,
      onNone: () =>
        Effect.logInfo(
          `commy zulip events: no queued rendering for message_id=${messageId}, reading it from history`,
        ).pipe(Effect.andThen(readFromHistory(messageId))),
    })
}

const skipWithLog = (line: string): Effect.Effect<ReadonlyArray<InboundEvent>> =>
  Effect.logInfo(line).pipe(Effect.as([] as ReadonlyArray<InboundEvent>))

const processSingleEvent = (
  evt: EventEnvelope,
  directory: DirectoryLookup,
  renderedFor: RenderedContentLookup,
  config: EventsConfig,
  seatHttp: Pick<ZulipHttp, 'get'>,
): Effect.Effect<ReadonlyArray<InboundEvent>, ZulipApiError | Schema.SchemaError> => {
  if (evt.type === 'message') {
    // The per-event brand decode (sender / ref / body / ts) now flows
    // through mapMessageEvent's SchemaError channel. A malformed channel
    // message is logged+skipped here so a single shape-violating event
    // can't crash the pump.
    return mapMessageEvent(
      evt,
      directory,
      config.boundIdentity,
      config.permalinkBase,
      renderedFor,
    ).pipe(
      Effect.tap((events) =>
        Effect.sync(() => {
          if (config.messageRefCache !== undefined) {
            populateCacheFromInboundEvents(config.messageRefCache, events)
          }
        }),
      ),
      Effect.catchTag('SchemaError', (err) =>
        skipWithLog(
          `commy zulip events: skipping event id=${evt.id} type=${evt.type}: ${err.message}`,
        ),
      ),
    )
  }
  if (evt.type === 'realm' && config.onRealmSettings !== undefined) {
    const onRealmSettings = config.onRealmSettings
    const parsedRealm = decodeZulipRealmEditingEvent(evt)
    if (Result.isFailure(parsedRealm)) {
      // A realm event in some other shape (op: 'update', an icon/logo
      // update_dict) is not this signal. Nothing to report and nothing
      // wrong — stay silent rather than logging on every admin change.
      return Effect.succeed([])
    }
    const editingAvailable = parsedRealm.success.data.allow_message_editing
    return editingAvailable === undefined
      ? Effect.succeed([])
      : onRealmSettings({ editingAvailable }).pipe(Effect.as([] as ReadonlyArray<InboundEvent>))
  }
  if (evt.type === 'reaction' && config.messageRefCache !== undefined) {
    const cache = config.messageRefCache
    const parsedReaction = decodeZulipReactionEvent(evt)
    if (Result.isFailure(parsedReaction)) {
      return skipWithLog(
        `commy zulip events: skipping malformed reaction event id=${evt.id}: ${parsedReaction.failure.message}`,
      )
    }
    const reaction = parsedReaction.success
    const eventsForTarget = (
      target: MessageRef,
    ): Effect.Effect<ReadonlyArray<InboundEvent>, ZulipApiError | Schema.SchemaError> =>
      reactionToInboundEvent(reaction, directory, target).pipe(Effect.map((ev) => [ev]))
    const resolveTarget: Effect.Effect<
      ReadonlyArray<InboundEvent>,
      Schema.SchemaError | ZulipApiError
    > = cache.get(String(reaction.message_id)).pipe(
      Option.match({
        onSome: eventsForTarget,
        onNone: () =>
          fetchMessageRef(seatHttp, reaction.message_id, config.permalinkBase).pipe(
            Effect.flatMap(
              Option.match({
                onNone: () => Effect.succeed([] as ReadonlyArray<InboundEvent>),
                onSome: (target) => {
                  cache.set(target.id, target)
                  return eventsForTarget(target)
                },
              }),
            ),
          ),
      }),
    )
    return resolveTarget.pipe(
      // Only Schema parse errors on the cache-miss /messages response and
      // the reaction's own brand decode get logged+skipped. Any other failure
      // of that read bubbles to the outer retry so the substrate's 429/BAD_QUEUE
      // recovery still drives.
      Effect.catchTag('SchemaError', (err) =>
        skipWithLog(
          `commy zulip events: skipping reaction event id=${evt.id}: ${describeError(err)}`,
        ),
      ),
    )
  }
  return Effect.succeed([])
}

/**
 * The unfold's carried state. `queue` is the queue this producer is
 * actually polling; `observedRegistrationQueueId` is the id the owning
 * inbox's registration held when it was last consulted, which is what
 * turns "the registration changed" into a decidable question — see
 * {@link EventsConfig.currentRegistration}.
 */
interface ProducerState {
  readonly queue: EventQueueCursor | undefined
  readonly observedRegistrationQueueId: Option.Option<string>
  readonly catchUp: Option.Option<CatchUp>
}

/** What a seat has yet to hear of the time it had no queue. */
interface Gap {
  readonly since: Timestamp
  /**
   * Messages delivered live since the queue was lost. The catch-up reads up to
   * the moment it is served, so it finds these again.
   */
  readonly heardLive: HashSet.HashSet<MessageId>
}

/** A catch-up still being tried while live events carry on. */
interface CatchUp {
  readonly gap: Gap
  /** Ends once the gap is read, or once it never will be. */
  readonly fiber: Fiber.Fiber<ReadonlyArray<InboundEvent>>
}

interface HeldUsers {
  readonly users: UsersById
  readonly standing: UsersStanding
  /**
   * The user changes heard on a queue whose own read is still owed. That read
   * may predate them, or come from a cache that does.
   */
  readonly heard: { readonly queueId: string; readonly changes: ReadonlyArray<EventEnvelope> }
}

const usersCurrentFor = (queueId: string, users: UsersById): HeldUsers => ({
  users,
  standing: UsersStanding.CurrentFor({ queueId }),
  heard: { queueId, changes: [] },
})

/** An earlier queue's changes may be older than a read made since, so they are left out. */
const changesHeardOn = (queueId: string, { heard }: HeldUsers): ReadonlyArray<EventEnvelope> =>
  heard.queueId === queueId ? heard.changes : []

/** How far the users a seat holds can be relied on. */
type UsersStanding = Data.TaggedEnum<{
  /** Every change is in them that came before this queue ended. */
  CurrentFor: { readonly queueId: string }
  BeingRead: {
    readonly queueId: string
    readonly read: Fiber.Fiber<Result.Result<UsersById, ZulipApiError | Schema.SchemaError>>
  }
  /** The last read failed, and is not tried again before this time in epoch milliseconds. */
  Unread: { readonly readAgainAt: number }
}>
const UsersStanding = Data.taggedEnum<UsersStanding>()

type Arrival = Data.TaggedEnum<{
  Live: { readonly events: ReadonlyArray<unknown> }
  CaughtUp: { readonly missed: ReadonlyArray<InboundEvent> }
}>
const Arrival = Data.taggedEnum<Arrival>()

const messageIdOf = (event: InboundEvent): Option.Option<MessageId> =>
  event.kind === 'message-posted' || event.kind === 'mention-received'
    ? Option.some(event.message.ref.id)
    : Option.none()

const missedIn = (gap: Gap, read: ReadonlyArray<InboundEvent>): ReadonlyArray<InboundEvent> =>
  markReplayed(
    read.filter(
      (event) => !Option.exists(messageIdOf(event), (id) => HashSet.has(gap.heardLive, id)),
    ),
  )

const withHeardLive = (gap: Gap, events: ReadonlyArray<InboundEvent>): Gap => ({
  ...gap,
  heardLive: HashSet.union(
    gap.heardLive,
    HashSet.fromIterable(Arr.getSomes(events.map(messageIdOf))),
  ),
})

type StepResult = readonly [ReadonlyArray<InboundEvent>, ProducerState]

/**
 * Stream-shaped Zulip events producer. Each step runs the
 * register→poll→advance loop once: lazily registers the events queue,
 * issues one long-poll GET, decodes per-event, advances the cursor
 * past any skipped events, and returns the new chunk + next queue
 * state. Recovery for the two adapter-handled errors is inline:
 *
 *   - `BAD_EVENT_QUEUE_ID` on the raw queue registers a fresh pair. If a
 *     watermark and a `replay` callback are wired, the gap window (since the
 *     last live message) is backfilled with `replayed: true` events. A
 *     backfill that is slow or fails carries on beside the poll. On the rendering
 *     queue alone it costs no message, so only that queue is replaced.
 *   - HTTP 429 sleeps for `retry_after` seconds via `Effect.sleep`
 *     (interruptible by fiber cancellation) and returns an empty chunk
 *     with the queue state unchanged. The next step retries the
 *     long-poll.
 *
 * Any other failure — non-recoverable `ZulipApiError`, response-shape
 * `SchemaError`, network error from `effect/http`'s HttpClient —
 * escapes the inner Effect and is caught by the surrounding
 * `Schedule`-based retry. Each retry attempt logs a
 * `transient error (attempt N)` breadcrumb; on the first chunk of
 * events after recovery, a `reconnected after N transient error(s)`
 * breadcrumb lands. Retry is unbounded by design — the realm can be
 * down for an arbitrarily long window and the bot must recover when
 * it comes back, matching the Discord substrate's gateway reconnect
 * shape. Backoff caps via `defaultRetrySchedule` at 30 s so the bot is
 * responsive once the realm heals.
 *
 * The resulting Stream's error channel is `never`: every recoverable
 * substrate hiccup is absorbed before reaching the consumer. The
 * pump's only remaining concern at the consumer end is dispatch
 * (notifier-side) errors, which it catches separately.
 */
interface BreadcrumbState {
  readonly consecutiveFailures: number
  readonly needsBreadcrumb: boolean
}

export const inboxEvents = (config: EventsConfig): Stream.Stream<InboundEvent> =>
  Stream.unwrap(
    Effect.gen(function* () {
      const watermark = config.watermarkStore ?? (yield* createWatermarkStore())
      const streamScope = yield* Effect.scope

      const breadcrumb = yield* Ref.make<BreadcrumbState>({
        consecutiveFailures: 0,
        needsBreadcrumb: false,
      })

      // Resume-outcome one-shot. The FIRST poll's terminal outcome (success vs
      // BAD_EVENT_QUEUE_ID) is the seat's resume verdict; transient errors
      // retry underneath so a network blip never reports a false 'missed'. A
      // later mid-life BAD_EVENT_QUEUE_ID must not re-report, so the report is
      // latched. No-op when the caller wired no hook (the non-resume path).
      const resumeReported = yield* Ref.make(false)
      const reportResume = (queueReplayed: boolean): Effect.Effect<void> => {
        const onResumeOutcome = config.onResumeOutcome
        if (onResumeOutcome === undefined) return Effect.void
        return Ref.getAndSet(resumeReported, true).pipe(
          Effect.flatMap((already) => (already ? Effect.void : onResumeOutcome(queueReplayed))),
        )
      }

      // Bounded fallback so the resume-verdict latch always completes. Arms B
      // (first poll succeeds → true) and C (first poll BAD_EVENT_QUEUE_ID →
      // false) both need the first poll to reach a terminal outcome; a poll that
      // never does — a deterministic decode SchemaError, a non-BAD_EVENT_QUEUE_ID
      // error, or a wedged 429 — retries forever under the never-give-up schedule
      // and the verdict is starved, hanging the seat's inline post/react await.
      // A scoped timer reports `false` (no resume → history catch-up) after the
      // bound, losing the race to any healthy poll (reportResume is one-shot, so
      // this no-ops once B or C fired) and winning only when the poll is starved.
      // Gated to a resuming seat — onResumeOutcome is wired solely for a genuine
      // resume — and scoped to the stream so it is interrupted when the pump ends.
      if (config.onResumeOutcome !== undefined) {
        yield* Effect.forkScoped(
          Effect.sleep(RESUME_VERDICT_FALLBACK).pipe(Effect.andThen(reportResume(false))),
        )
      }

      const recordTransientFailure = (cause: unknown): Effect.Effect<void> =>
        Ref.modify(breadcrumb, (s) => {
          const consecutiveFailures = s.consecutiveFailures + 1
          return [consecutiveFailures, { consecutiveFailures, needsBreadcrumb: true }] as const
        }).pipe(
          Effect.flatMap((consecutiveFailures) =>
            Effect.logInfo(
              `commy zulip events: transient error (attempt ${consecutiveFailures}): ${describeError(cause)}`,
            ),
          ),
        )

      const recordRecovery: Effect.Effect<void> = Ref.modify(breadcrumb, (s) =>
        s.needsBreadcrumb
          ? [Option.some(s.consecutiveFailures), { consecutiveFailures: 0, needsBreadcrumb: false }]
          : [Option.none<number>(), s],
      ).pipe(
        Effect.flatMap(
          Option.match({
            onNone: () => Effect.void,
            onSome: (consecutiveFailures) => {
              const noun = consecutiveFailures === 1 ? 'error' : 'errors'
              return Effect.logInfo(
                `commy zulip events: reconnected after ${consecutiveFailures} transient ${noun}`,
              )
            },
          }),
        ),
      )

      // The queue's owning principal, resolved on every poll rather than
      // captured once: a seat that rebinds (a fresh conversation on the same MCP child)
      // must not go on polling through the previous bot's credential.
      const queueHttp: Effect.Effect<
        Pick<ZulipHttp, 'get' | 'post' | 'delete'>,
        UnboundEphemeralSession
      > = config.queueHttp ?? Effect.succeed(config.http)

      const registerFreshQueue: Effect.Effect<
        EventQueueCursor,
        ZulipApiError | Schema.SchemaError | UnboundEphemeralSession
      > = queueHttp.pipe(
        Effect.flatMap((http) => registerQueue(http, config.queueIdleTimeoutSecs)),
        Effect.tap((q) => config.onQueueRegister?.(q) ?? Effect.void),
        // A (re-)register is the one moment a seat can silently lose its
        // backlog: the new queue starts at the server's current
        // last_event_id, so anything that arrived while no queue existed
        // is gone. Recording it means a gap in the record has a visible
        // cause rather than looking like a quiet realm.
        Effect.tap((q) =>
          Effect.logInfo(
            `commy zulip events: registered queue_id=${q.queueId} last_event_id=${q.lastEventId}`,
          ),
        ),
      )

      // A user who changes while no queue is listening is missed, so a new
      // queue means a new read.
      const usersRef = yield* Ref.make(Option.none<HeldUsers>())
      const holdUsers = (held: HeldUsers): Effect.Effect<HeldUsers> =>
        Ref.set(usersRef, Option.some(held)).pipe(Effect.as(held))
      const readUsers = config.resolveDirectory().pipe(Effect.map(({ byId }) => byId))

      const takeUpUsersRead = (
        held: HeldUsers,
        { queueId, read }: Data.TaggedEnum.Value<UsersStanding, 'BeingRead'>,
      ): Effect.Effect<HeldUsers, Schema.SchemaError> =>
        Effect.gen(function* () {
          if (read.pollUnsafe() === undefined) return held
          const answer = yield* Fiber.join(read)
          if (Result.isFailure(answer)) {
            yield* Effect.logInfo(
              `commy zulip events: user list not read for queue_id=${queueId}, going by the one held: ${describeError(answer.failure)}`,
            )
            const now = yield* Clock.currentTimeMillis
            return yield* holdUsers({
              ...held,
              standing: UsersStanding.Unread({
                readAgainAt: now + Duration.toMillis(USERS_READ_SPACING),
              }),
            })
          }
          const users = yield* Effect.reduce(
            changesHeardOn(queueId, held),
            () => answer.success,
            afterUserChange,
          )
          return yield* holdUsers(usersCurrentFor(queueId, users))
        })

      const readUsersAnew = (held: HeldUsers, queueId: string) =>
        Effect.gen(function* () {
          const read = yield* readUsers.pipe(Effect.result, Effect.forkIn(streamScope))
          const standing = UsersStanding.BeingRead({ queueId, read })
          const reading = yield* holdUsers({ ...held, standing })
          yield* Fiber.await(read).pipe(Effect.timeoutOption(HOLD_LIVE_FOR))
          return yield* takeUpUsersRead(reading, standing)
        })

      /**
       * A seat that already holds some users never waits long for newer ones,
       * because whatever keeps it from reading them would keep it from hearing
       * anything. A catch-up still owed is a sign that the realm is refusing
       * the account both are read on, so the read waits for that to end.
       */
      const usersAsOf = (
        queueId: string,
        catchUp: ProducerState['catchUp'],
      ): Effect.Effect<HeldUsers, ZulipApiError | Schema.SchemaError> =>
        Effect.gen(function* () {
          const current = yield* Ref.get(usersRef)
          if (Option.isNone(current)) {
            return yield* holdUsers(usersCurrentFor(queueId, yield* readUsers))
          }
          const held = current.value
          if (Option.isSome(catchUp)) return held
          const readAnew = readUsersAnew(held, queueId)
          return yield* UsersStanding.$match(held.standing, {
            CurrentFor: (standing) =>
              standing.queueId === queueId ? Effect.succeed(held) : readAnew,
            BeingRead: (standing) =>
              standing.queueId === queueId
                ? takeUpUsersRead(held, standing)
                : Fiber.interrupt(standing.read).pipe(Effect.andThen(readAnew)),
            Unread: ({ readAgainAt }) =>
              Clock.currentTimeMillis.pipe(
                Effect.flatMap((now) => (now < readAgainAt ? Effect.succeed(held) : readAnew)),
              ),
          })
        })

      const recordUserChange = (
        queueId: string,
        catchUp: ProducerState['catchUp'],
        evt: EventEnvelope,
      ) =>
        Effect.gen(function* () {
          const held = yield* usersAsOf(queueId, catchUp)
          const users = yield* afterUserChange(held.users, evt)
          const isCurrent = held.standing._tag === 'CurrentFor' && held.standing.queueId === queueId
          yield* holdUsers(
            isCurrent
              ? usersCurrentFor(queueId, users)
              : {
                  ...held,
                  users,
                  heard: { queueId, changes: Arr.append(changesHeardOn(queueId, held), evt) },
                },
          )
        })

      /** None when the realm no longer holds the rendering queue. */
      const renderingsBeside = (
        queue: EventQueueCursor,
        events: ReadonlyArray<unknown>,
      ): Effect.Effect<
        Option.Option<QueuedRenderings>,
        ZulipApiError | Schema.SchemaError | UnboundEphemeralSession
      > =>
        queueHttp.pipe(
          Effect.flatMap((http) =>
            takeRenderings(http, queue.renderings, messageIdsIn(events)).pipe(
              Effect.asSome,
              Effect.catchIf(
                (e) => e._tag === 'ZulipApiError' && isQueueGone(e),
                () => Effect.succeedNone,
              ),
            ),
          ),
        )

      const withNewRenderingQueue = (
        queue: EventQueueCursor,
      ): Effect.Effect<
        EventQueueCursor,
        ZulipApiError | Schema.SchemaError | UnboundEphemeralSession
      > =>
        queueHttp.pipe(
          Effect.flatMap((http) => registerRenderingQueue(http, config.queueIdleTimeoutSecs)),
          Effect.tap((renderings) =>
            Effect.logInfo(
              `commy zulip events: replaced rendering queue_id=${queue.renderings.queueId} with queue_id=${renderings.queueId}`,
            ),
          ),
          Effect.map((renderings) => ({ ...queue, renderings })),
        )

      const readRegistration: Effect.Effect<Option.Option<EventQueueCursor>> =
        config.currentRegistration ?? Effect.succeedNone

      /**
       * Recovery from an expired queue spans two collections: the replay
       * snapshot covers everything up to the instant its HTTP call was served,
       * and the fresh queue covers everything after `POST /register` fixed its
       * baseline. Register FIRST so those two overlap. Replaying first leaves a
       * window between them — the snapshot's upper bound is open and nothing
       * carries the boundary into the register — and a message posted in that
       * window is in neither set, with no error and no watermark trace.
       *
       * Overlapping instead can deliver a message both replayed and live. That
       * is the trade the snapshot's lower bound already makes (`timestamp >=
       * since`, inclusive), and the pump's dedup absorbs the duplicate.
       *
       * A catch-up still being tried when the next queue is lost starts over
       * from its own, older `since`, because a read already under way may miss
       * what the second loss cost.
       */
      const handleBadQueue = (
        state: ProducerState,
      ): Effect.Effect<StepResult, ZulipApiError | Schema.SchemaError | UnboundEphemeralSession> =>
        Effect.gen(function* () {
          yield* reportResume(false)
          const lastHeard = yield* watermark.get()
          // The registration the inbox holds still names the queue that just
          // died, so this replaces the polled queue but leaves the observed
          // registration id alone — a later genuine flip must still register
          // as a change.
          const freshQueue = yield* registerFreshQueue
          const next: ProducerState = { ...state, queue: freshQueue, catchUp: Option.none() }
          yield* Option.match(state.catchUp, {
            onNone: () => Effect.void,
            onSome: ({ fiber }) => Fiber.interrupt(fiber),
          })
          const owed = Option.orElse(
            Option.map(state.catchUp, ({ gap }) => gap),
            () => Option.map(lastHeard, (since): Gap => ({ since, heardLive: HashSet.empty() })),
          )
          if (config.replay === undefined || Option.isNone(owed)) {
            return [[], next] as const
          }
          const gap = owed.value
          const fiber = yield* config.replay(gap.since).pipe(
            Effect.tapError((err) =>
              Effect.logInfo(
                `commy zulip events: gap-replay failed after BAD_EVENT_QUEUE_ID (${err._tag}): ${err.message}`,
              ),
            ),
            Effect.retry({ schedule: catchUpRetrySchedule, while: mayYetBeServed }),
            Effect.catchTag('InboxError', () =>
              Effect.logWarning(
                `commy zulip events: gap-replay given up, messages since ts=${gap.since} may be missing`,
              ).pipe(Effect.as<ReadonlyArray<InboundEvent>>([])),
            ),
            Effect.forkIn(streamScope),
          )
          const read = yield* Fiber.join(fiber).pipe(Effect.timeoutOption(HOLD_LIVE_FOR))
          return Option.match(read, {
            onNone: (): StepResult => [[], { ...next, catchUp: Option.some({ gap, fiber }) }],
            onSome: (events): StepResult => [missedIn(gap, events), next],
          })
        })

      const adoptRegistration = (state: ProducerState): Effect.Effect<ProducerState> =>
        Effect.gen(function* () {
          const registration = yield* readRegistration
          // Adopt only what the inbox has re-registered *since we last looked*.
          // Testing "differs from the queue I'm polling" instead would abandon a
          // resumed persisted queue on the very first poll, because
          // `initialQueue` deliberately prefers the persisted queue over the
          // register-time one — they differ by design, and that difference is
          // not a flip. Do not simplify this back to a difference test.
          const adoption: Option.Option<EventQueueCursor> = Option.filter(
            registration,
            (r) => !Equal.equals(Option.some(r.queueId), state.observedRegistrationQueueId),
          )
          const observed: ProducerState = Option.match(adoption, {
            onNone: () => state,
            onSome: (r) => ({
              ...state,
              queue: r,
              observedRegistrationQueueId: Option.some(r.queueId),
            }),
          })
          // An adoption displaces the polled queue without passing through
          // `registerFreshQueue`, where the register record lives — leaving the
          // one queue change with no line behind it. The adopted id does reach
          // the next batch line, so a swap is deducible from an id that differs
          // between two adjacent observations; but deducing a transition from
          // adjacent observations is the thing this record exists to end. The
          // shape follows the register line, since the two describe the same
          // kind of event from opposite ends.
          yield* Option.match(adoption, {
            onNone: () => Effect.void,
            onSome: (r) =>
              Effect.logInfo(
                `commy zulip events: adopted queue_id=${r.queueId} last_event_id=${r.lastEventId} replaced=${Option.getOrElse(Option.fromNullishOr(state.queue?.queueId), () => 'none')}`,
              ),
          })
          return observed
        })

      const pollOnce = (
        state: ProducerState,
      ): Effect.Effect<StepResult, ZulipApiError | Schema.SchemaError> =>
        Effect.gen(function* () {
          // Ending the step here keeps the queue even if its first poll fails.
          if (state.queue === undefined) {
            return [[], { ...state, queue: yield* registerFreshQueue }] as const
          }
          const currentQueue = state.queue
          const seatHttp = yield* queueHttp
          const poll = awaitEvents(seatHttp, currentQueue).pipe(
            Effect.map((events) => Arrival.Live({ events })),
          )
          // Cutting the poll short loses nothing, because Zulip holds an event
          // until a later poll names a position past it.
          const arrival = yield* Option.match(state.catchUp, {
            onNone: () => poll,
            onSome: ({ gap, fiber }) =>
              Effect.raceFirst(
                Fiber.join(fiber).pipe(
                  Effect.map((read) => Arrival.CaughtUp({ missed: missedIn(gap, read) })),
                ),
                poll,
              ),
          })
          if (arrival._tag === 'CaughtUp') {
            return [arrival.missed, { ...state, catchUp: Option.none() }] as const
          }
          const received = arrival.events
          // The poll returned, so the queue this step polled is live. On the
          // first poll that is the resume verdict: the surviving queue is
          // replaying the backlog — report it so history catch-up stands down.
          yield* reportResume(true)
          if (Arr.isReadonlyArrayEmpty(received)) {
            return [[], { ...state, queue: currentQueue }] as const
          }
          const beside = yield* renderingsBeside(currentQueue, received)
          if (Option.isNone(beside)) {
            // The raw queue hands this batch over again on the next poll. To
            // deliver it now would lose the new queue if a read then failed,
            // and each retry would register another.
            const queue = yield* withNewRenderingQueue(currentQueue)
            return [[], { ...state, queue }] as const
          }
          const renderings = beside.value
          const renderedFor = renderedContentFrom(renderings, config.http)
          let maxId = currentQueue.lastEventId
          const mapped: InboundEvent[] = []
          const receivedIds: number[] = []
          for (const rawEvt of received) {
            const envelope = decodeEventEnvelope(rawEvt)
            if (Result.isFailure(envelope)) {
              // Per-event envelope decode. The events array
              // is unwrapped loosely above so a single bad item can't fail
              // the batch — but we still need {id, type} to log+skip and
              // to advance the queue cursor. Without id we can't advance,
              // so a missing-id envelope is logged and dropped without
              // contributing to maxId; subsequent valid events will still
              // pull the cursor forward.
              yield* Effect.logInfo(
                `commy zulip events: skipping event with malformed envelope: ${envelope.failure.message}`,
              )
              continue
            }
            const evt = envelope.success
            receivedIds.push(evt.id)
            if (evt.id > maxId) maxId = evt.id
            if (evt.type === 'realm_user') {
              yield* recordUserChange(currentQueue.queueId, state.catchUp, evt).pipe(
                Effect.catchTag('SchemaError', (err) =>
                  skipWithLog(
                    `commy zulip events: skipping event id=${evt.id} type=${evt.type}: ${err.message}`,
                  ),
                ),
              )
              continue
            }
            const { users } = yield* usersAsOf(currentQueue.queueId, state.catchUp)
            const directory = directoryOfUsers(users)
            mapped.push(
              ...(yield* processSingleEvent(evt, directory, renderedFor, config, seatHttp)),
            )
          }
          for (const ev of mapped) {
            if (ev.kind === 'message-posted' || ev.kind === 'mention-received') {
              yield* watermark.advance(ev.message.ts)
            }
          }
          const drained: EventQueueCursor = {
            queueId: currentQueue.queueId,
            lastEventId: maxId,
            renderings: renderings.next,
          }
          if (config.onQueueAdvance !== undefined && maxId > currentQueue.lastEventId) {
            yield* config.onQueueAdvance(drained)
          }
          // The arrival record. Without it, "the event never reached this seat"
          // and "the seat received it and discarded it" are indistinguishable
          // from outside — exactly the ambiguity that stalled comms-9iro. The
          // raw substrate ids are what an investigator correlates against the
          // realm; `mapped` is what the pump then gets a chance to drop.
          if (receivedIds.length > 0) {
            yield* Effect.logInfo(
              `commy zulip events: batch queue_id=${currentQueue.queueId} last_event_id=${currentQueue.lastEventId}->${maxId} received=${receivedIds.length} mapped=${mapped.length} ids=[${receivedIds.join(',')}]`,
            )
          }
          const catchUp = Option.map(state.catchUp, ({ gap, fiber }) => ({
            gap: withHeardLive(gap, mapped),
            fiber,
          }))
          return [mapped, { ...state, queue: drained, catchUp }] as const
        }).pipe(
          // catchTag covers ALL ZulipApiError; the branches conditionally
          // re-fail with `Effect.fail(e)` so the surviving non-recoverable
          // errors stay in the E channel for the surrounding retry. Using
          // `catchIf` with a refined type guard would type-erase ZulipApiError
          // entirely after the first call — the predicate's `e is ZulipApiError`
          // shape removes the whole class regardless of the runtime filter,
          // letting unhandled errors slip past the type system.
          Effect.catchTag('ZulipApiError', (e) => {
            if (isQueueGone(e)) return handleBadQueue(state)
            if (e.status === 429) {
              const retryAfter = e.retryAfter ?? 1
              return Effect.logWarning(
                `commy zulip events: rate-limited on /events (429), backing off ${retryAfter}s`,
              ).pipe(
                Effect.andThen(Effect.sleep(Duration.seconds(retryAfter))),
                Effect.as([[], state] as StepResult),
              )
            }
            return Effect.fail(e)
          }),
          // The seat holds no binding, so it owns no queue to poll and must not
          // mint one here — registering belongs to `subscribe`, which binds.
          //
          // Idle rather than fail, and idle rather than latch. Failing would
          // enter the never-give-up retry and hot-spin against the realm;
          // latching would reproduce comms-9iro, where a seat that lost one
          // early race stayed deaf for the pump's whole lifetime with no
          // recovery. Returning an empty step keeps the unfold alive so the
          // NEXT step re-reads `currentRegistration` — a subscribe that binds
          // later registers a queue and this producer adopts it.
          Effect.catchTag('UnboundEphemeralSession', () =>
            Effect.sleep(UNBOUND_IDLE_INTERVAL).pipe(Effect.as([[], state] as StepResult)),
          ),
        )

      // Whatever ends a queue just taken over has to know it was taken over, or
      // the next step takes the same one over again.
      const step = (state: ProducerState) => Effect.flatMap(adoptRegistration(state), pollOnce)

      const stepWithRetry = (
        state: ProducerState,
      ): Effect.Effect<readonly [ReadonlyArray<InboundEvent>, Option.Option<ProducerState>]> =>
        step(state).pipe(
          Effect.tapError(recordTransientFailure),
          Effect.retry(defaultRetrySchedule),
          Effect.tap(([events]) => (events.length > 0 ? recordRecovery : Effect.void)),
          Effect.map(([events, nextState]) => [events, Option.some(nextState)] as const),
          // defaultRetrySchedule never gives up — orDie narrows the type-level
          // E from "ZulipApiError | SchemaError" to `never` so the Stream
          // can be `Stream<InboundEvent, never>`. The defect path is
          // unreachable at runtime.
          Effect.orDie,
        )

      // Seed the observed id from the registration as it stands *now*, so the
      // registration that was already in place at construction is never
      // mistaken for a flip — `initialQueue` may legitimately be a resumed
      // persisted queue that the registration does not name.
      const initialRegistration = yield* readRegistration
      return Stream.paginate(
        {
          queue: config.initialQueue,
          observedRegistrationQueueId: Option.map(initialRegistration, (r) => r.queueId),
          catchUp: Option.none(),
        } satisfies ProducerState,
        stepWithRetry,
      )
    }),
  )
