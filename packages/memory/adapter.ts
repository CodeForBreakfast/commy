/**
 * In-memory reference adapter for AgentComms.
 *
 * Substrate-free implementation of every port. Passing the contract suite
 * (testing/contract.ts) is the spec. Drives two consumers: the suite itself
 * (kept honest by running it against an in-memory backend) and any driving
 * adapter that wants a working AgentComms without standing up a real
 * substrate.
 *
 * Lifecycle mirrors the port: the adapter is unauthenticated at
 * construction, `acquire(name)` binds it to an identity, ports operate
 * as that identity, `release()` clears the binding. See `IdentityPort`
 * in core/ports.ts for the full contract.
 *
 * Mutable substrate state lives in fiber-safe references created by the
 * construction Effect — the monotonic id counters and the acquired-identity
 * binding in `Ref`s, the pending-event buffer in an unbounded `Queue`.
 * Counter allocation is an atomic `Ref.getAndUpdate`; the acquire
 * check-then-set is a single `Ref.modify`, so concurrent posters/acquirers
 * under `Effect.all` allocate distinct ids and bind exactly once instead of
 * racing between read and write.
 */

import type {
  AcquiredIdentity,
  AgentComms,
  BindError,
  ChannelDescription,
  ChannelId,
  ChannelName,
  ChannelPermalink,
  ChannelRef,
  Credentials,
  Directory,
  HistoryReader,
  Identity,
  IdentityKind,
  IdentityOrigin,
  IdentityPort,
  InboundEvent,
  Message,
  MessageBody as MessageBodyType,
  MessageId,
  MessageInbox,
  MessagePermalink,
  MessagePublisher,
  MessageRef,
  PostOpts,
  Presence,
  Range,
  Reaction,
  RecentThread,
  SubscriptionTarget,
  ThreadName,
  ThreadPermalink,
  Timestamp as TimestampType,
} from '@commy/core/ports'
import {
  type BotName,
  ChannelDescriptionRejected,
  ChannelPermalinkSchema,
  decodeChannelId,
  decodeChannelName,
  decodeDisplayName,
  decodeIdentityId,
  decodeMessageBody,
  decodeMessageId,
  decodeThreadName,
  decodeTimestamp,
  type Emoji,
  HistoryError,
  IdentityError,
  Mention,
  MessageEditRefused,
  MessagePermalinkSchema,
  MessageRejected,
  mentionsIdentity,
  notifiesIdentity,
  PublisherError,
  ThreadPermalinkSchema,
  UnboundEphemeralSession,
  UnknownChannel,
  UnknownIdentity,
  UnresolvedMention,
} from '@commy/core/ports'
import {
  Array as Arr,
  Clock,
  Duration,
  Effect,
  Equal,
  Filter,
  HashMap,
  HashSet,
  Option,
  Order,
  Predicate,
  Queue,
  Ref,
  Result,
  type Schema,
  Stream,
} from 'effect'

// Synthesised, stable permalinks. The memory substrate has no web
// client, so these are deliberately fake `memory://` URIs — their only job is to
// let the MCP tools rig assert that the permalink field is plumbed on every
// surface without a live Zulip realm. They mirror the message/channel/topic
// shape the real Zulip narrow builder produces.
const MEMORY_REALM = 'memory://commy'
const synthChannelPermalink = (id: ChannelId): ChannelPermalink =>
  ChannelPermalinkSchema.make(`${MEMORY_REALM}/channel/${id}`)
const synthTopicPermalink = (id: ChannelId, topic: ThreadName): ThreadPermalink =>
  ThreadPermalinkSchema.make(`${synthChannelPermalink(id)}/topic/${topic}`)
const synthMessagePermalink = (
  id: ChannelId,
  messageId: MessageId,
  topic?: ThreadName,
): MessagePermalink =>
  MessagePermalinkSchema.make(
    topic === undefined
      ? `${synthChannelPermalink(id)}/near/${messageId}`
      : `${synthTopicPermalink(id, topic)}/near/${messageId}`,
  )

interface StoredMessage {
  readonly ref: MessageRef
  readonly sender: Identity
  readonly body: MessageBodyType
  readonly ts: TimestampType
  readonly mentions: ReadonlyArray<Mention>
}

interface Binding {
  readonly acquiredName: BotName
  readonly identity: Identity
  readonly credentials: Credentials
  readonly origin: IdentityOrigin
}

type Emit = (event: InboundEvent) => void

interface SeatFanOut {
  readonly onPost: (stored: StoredMessage) => Effect.Effect<void>
  readonly onReaction: (
    messageId: string,
    kind: 'reaction-added' | 'reaction-removed',
    emoji: Emoji,
    by: Identity,
  ) => Effect.Effect<void>
}

export interface MemoryAdapterConfig {
  /**
   * When set, `acquire(name)` succeeds only for names in this list and
   * throws `UnknownIdentity` otherwise — used by the contract suite to
   * exercise Discord-shaped pre-minted-pool semantics. Omit for the
   * default Zulip-shaped "always succeeds" behaviour.
   */
  readonly acquirableNames?: ReadonlyArray<string>
  /**
   * Bind this seat to an identity when a write reaches for a bound identity
   * with nothing bound yet — the same mint seam the Zulip adapter exposes,
   * so a driving adapter wires one strategy and both substrates honour it.
   *
   * Omitted, a write on an unbound seat refuses with
   * `UnboundEphemeralSession` rather than dying. That is a change from this
   * adapter's older "calling before acquire is a defect" contract: the port
   * now declares the failure, so a caller that could not bind gets something
   * it can catch and act on instead of a defect it cannot.
   */
  readonly bindOnDemand?: Effect.Effect<AcquiredIdentity, BindError>
  /**
   * Identity kind bound on acquire. Defaults to `agent` — pass `human`
   * to model a human-facing client.
   */
  readonly selfKind?: IdentityKind
  /**
   * Longest channel description this substrate will store, in characters.
   * Anything longer is refused with `ChannelDescriptionRejected` rather than
   * stored truncated — the same refusal a real substrate makes, so the
   * contract suite exercises that path here too.
   *
   * The default is deliberately *not* Zulip's 1024. Memory is a peer
   * substrate with its own limit, not a Zulip emulator, and a contract suite
   * that reads the limit from the environment it is given rather than
   * assuming a number is the thing worth proving.
   */
  readonly channelDescriptionLimit?: number
  /**
   * Longest message body this substrate will store, in characters. A longer
   * body is refused with `MessageRejected` on post and edit rather than stored
   * clipped. Like the description limit, the default is memory's own number
   * and not Zulip's.
   */
  readonly messageLengthLimit?: number
  /**
   * Longest thread name this substrate keeps, in characters. A longer name is
   * stored cut to this length, as a real substrate cuts an over-long topic, and
   * the returned ref carries the name that was kept. Like the description
   * limit, deliberately not Zulip's number.
   */
  readonly threadNameLimit?: number
}

/** What one seat decides for itself; the limits belong to the realm it sits on. */
export type MemorySeatConfig = Pick<
  MemoryAdapterConfig,
  'acquirableNames' | 'bindOnDemand' | 'selfKind'
>

const DEFAULT_CHANNEL_DESCRIPTION_LIMIT = 512
const DEFAULT_MESSAGE_LENGTH_LIMIT = 4096
const DEFAULT_THREAD_NAME_LIMIT = 48

export type MemoryAdapter = AgentComms & {
  /**
   * Make a channel addressable. Returns the same ref for repeated
   * names so callers can stash it once and re-seed cheaply.
   */
  readonly seedChannel: (name: string) => Effect.Effect<ChannelRef, Schema.SchemaError>
  /**
   * Provision a peer identity (kind=agent by default). Returns the
   * existing identity for repeat names so tests can re-resolve safely.
   */
  readonly seedAgent: (name: string) => Effect.Effect<Identity, Schema.SchemaError>
  /**
   * Same as `seedAgent` but yields kind=human — used by directory
   * tests and for modelling humans in MCP plugin tests.
   */
  readonly seedHuman: (name: string) => Effect.Effect<Identity, Schema.SchemaError>
  /** Deactivate `agent`, so the directory no longer lists it. */
  readonly deactivateAgent: (agent: Identity) => Effect.Effect<void>
  /** Report `presence` for `human` from `directory.presence` from now on. */
  readonly setPresence: (
    human: Identity,
    presence: Exclude<Presence, 'unknown'>,
  ) => Effect.Effect<void>
  /**
   * Inject a message authored by `peer` (sender ≠ the bound self) into the
   * substrate, running the same fan-out as a real post. The contract's
   * mention-floor tests use this to prove a peer's @-mention of self surfaces
   * on self's `events()` — a shape the single-identity `publisher.post`
   * (always authored as self) cannot express. Unlike `post`, requires no
   * bound identity: the peer is the author, not the adapter's own binding.
   */
  readonly peerPost: (
    peer: Identity,
    channel: ChannelName,
    body: MessageBodyType,
    opts?: PostOpts,
  ) => Effect.Effect<MessageRef, UnknownChannel>
  /**
   * Stand up another seat on this adapter's realm. It starts unacquired,
   * sees the same members, channels and messages, and keeps its own
   * binding and subscriptions.
   */
  readonly newSeat: (config?: MemorySeatConfig) => Effect.Effect<MemoryAdapter>
}

const inRange =
  (range: Range) =>
  (m: StoredMessage): boolean => {
    if (range.since !== undefined && m.ts < range.since) return false
    if (range.until !== undefined && m.ts > range.until) return false
    return true
  }

// Zulip's personal-mention markup, and the code regions it renders no mention
// inside. Groups are left out: the store has none.
const MENTION_MARKUP = /@\*\*([^*]+)\*\*/g
const DISAMBIGUATED = /^(.*)\|(\d+)$/
const CODE_REGIONS = /```[\s\S]*?```|~~~[\s\S]*?~~~|(`+)[\s\S]*?\1/g

const mentionedNames = (body: string): ReadonlyArray<string> =>
  Arr.map([...body.replace(CODE_REGIONS, ' ').matchAll(MENTION_MARKUP)], ([, name]) => name ?? '')

// Zulip's wildcards, matched case-sensitively as `zerver/lib/mention.py` does.
const CHANNEL_WILDCARDS: ReadonlySet<string> = new Set(['all', 'everyone', 'stream', 'channel'])
const TOPIC_WILDCARD = 'topic'

const wildcardMention = (token: string): Option.Option<Mention> =>
  CHANNEL_WILDCARDS.has(token)
    ? Option.some(Mention.ChannelWildcardMention())
    : token === TOPIC_WILDCARD
      ? Option.some(Mention.TopicWildcardMention())
      : Option.none()

const toMessage = (stored: StoredMessage, reactions: ReadonlyArray<Reaction>): Message => ({
  ref: stored.ref,
  sender: stored.sender,
  body: stored.body,
  ts: stored.ts,
  mentions: stored.mentions,
  reactions,
})

// The state every seat on one realm shares, and the fan-out of each seat on
// it, so a post or a reaction reaches every seat that hears it.
const makeRealm = (config: MemoryAdapterConfig) =>
  Effect.gen(function* () {
    const presenceByIdentity = new Map<string, Presence>()
    const channelsById = new Map<string, ChannelRef>()
    const channelsByName = new Map<string, ChannelRef>()
    const identitiesById = new Map<string, Identity>()
    const identitiesByName = new Map<string, Identity>()
    const deactivatedIdentities = new Set<string>()
    const messagesByChannel = new Map<string, StoredMessage[]>()
    const messagesById = new Map<string, StoredMessage>()
    const reactionsByMessage = new Map<string, Map<Emoji, Set<string>>>()
    // Resolution is a status kept separate from the (always-clean) thread name,
    // per channel id → set of resolved thread names. Overlaid onto a ref's
    // thread at read time so a later resolve/unresolve is reflected without
    // rewriting stored messages.
    const resolvedThreadsByChannel = new Map<string, Set<string>>()
    // A channel's standing description, per channel id. Absent from the map is
    // the undescribed state — the port models that as Option.none, so there is
    // no blank-string entry to tell apart from a missing one.
    const descriptionsByChannel = new Map<string, ChannelDescription>()
    const descriptionLimit = config.channelDescriptionLimit ?? DEFAULT_CHANNEL_DESCRIPTION_LIMIT
    const threadNameLimit = config.threadNameLimit ?? DEFAULT_THREAD_NAME_LIMIT
    const messageLimit = config.messageLengthLimit ?? DEFAULT_MESSAGE_LENGTH_LIMIT
    const nextChannelId = yield* Ref.make(1)
    const nextIdentityId = yield* Ref.make(1)
    const nextMessageId = yield* Ref.make(1)
    const nextCredentialsId = yield* Ref.make(1)
    const nextTs = yield* Ref.make(Math.floor((yield* Clock.currentTimeMillis) / 1000))
    // The sender of the notices the substrate posts itself. It is no member,
    // so the directory never lists it.
    const notificationBot: Identity = {
      id: yield* decodeIdentityId('notification-bot').pipe(Effect.orDie),
      name: yield* decodeDisplayName('Notification Bot').pipe(Effect.orDie),
      kind: 'agent',
    }
    const seats = new Set<SeatFanOut>()
    return {
      presenceByIdentity,
      channelsById,
      channelsByName,
      identitiesById,
      identitiesByName,
      deactivatedIdentities,
      messagesByChannel,
      messagesById,
      reactionsByMessage,
      resolvedThreadsByChannel,
      descriptionsByChannel,
      descriptionLimit,
      threadNameLimit,
      messageLimit,
      nextChannelId,
      nextIdentityId,
      nextMessageId,
      nextCredentialsId,
      nextTs,
      notificationBot,
      seats,
    }
  })

type MemoryRealm = Effect.Success<ReturnType<typeof makeRealm>>

export const memoryAdapter = (config: MemoryAdapterConfig = {}): Effect.Effect<MemoryAdapter> =>
  makeRealm(config).pipe(Effect.flatMap((realm) => memorySeat(realm, config)))

const memorySeat = (realm: MemoryRealm, config: MemorySeatConfig): Effect.Effect<MemoryAdapter> =>
  Effect.gen(function* () {
    const {
      presenceByIdentity,
      channelsById,
      channelsByName,
      identitiesById,
      identitiesByName,
      deactivatedIdentities,
      messagesByChannel,
      messagesById,
      reactionsByMessage,
      resolvedThreadsByChannel,
      descriptionsByChannel,
      descriptionLimit,
      threadNameLimit,
      messageLimit,
      nextChannelId,
      nextIdentityId,
      nextMessageId,
      nextCredentialsId,
      nextTs,
      notificationBot,
      seats,
    } = realm
    const refuseOverlongBody = (
      operation: 'post' | 'edit',
      body: MessageBodyType,
    ): Effect.Effect<void, MessageRejected> =>
      body.length > messageLimit
        ? Effect.fail(
            new MessageRejected({
              operation,
              substrate: 'memory',
              detail: `message is too long (limit: ${messageLimit} characters, got ${body.length})`,
            }),
          )
        : Effect.void
    const isThreadResolved = (channelId: string, threadName: string): boolean =>
      resolvedThreadsByChannel.get(channelId)?.has(threadName) ?? false
    const withThreadResolution = (stored: StoredMessage): StoredMessage =>
      Option.match(stored.ref.thread, {
        onNone: () => stored,
        onSome: (thread) => ({
          ...stored,
          ref: {
            ...stored.ref,
            thread: Option.some({
              ...thread,
              resolved: isThreadResolved(stored.ref.channel.id, thread.name),
            }),
          },
        }),
      })

    const bound = yield* Ref.make(Option.none<Binding>())

    const allowlist =
      config.acquirableNames === undefined ? undefined : new Set(config.acquirableNames)
    const selfKind: IdentityKind = config.selfKind ?? 'agent'

    const fanOutToSeats = (f: (seat: SeatFanOut) => Effect.Effect<void>): Effect.Effect<void> =>
      Effect.forEach(seats, f, { discard: true })

    const allocId = (counter: Ref.Ref<number>): Effect.Effect<number> =>
      Ref.getAndUpdate(counter, (n) => n + 1)

    // Reports which arm it took, so `acquire` reads the origin of the bind off
    // the registration itself instead of probing the map a second time. Callers
    // seeding a peer discard it — an origin only means something for the
    // identity a seat binds AS.
    const registerIdentity = (
      name: string,
      kind: IdentityKind,
    ): Effect.Effect<
      { readonly identity: Identity; readonly origin: IdentityOrigin },
      Schema.SchemaError
    > =>
      Effect.gen(function* () {
        const existing = identitiesByName.get(name)
        if (existing !== undefined) return { identity: existing, origin: 'existing' as const }
        const id = yield* decodeIdentityId(String(yield* allocId(nextIdentityId))).pipe(
          Effect.orDie,
        )
        const displayName = yield* decodeDisplayName(name)
        const identity: Identity = { id, name: displayName, kind }
        identitiesById.set(id, identity)
        identitiesByName.set(name, identity)
        return { identity, origin: 'minted' as const }
      })

    // Zulip derives a bot's address from the lowercased name, so a name that
    // differs from a member's only by case asks for the same address.
    const isCaseVariantOfExisting = (name: string): boolean =>
      !identitiesByName.has(name) &&
      Arr.some([...identitiesByName.keys()], (held) => held.toLowerCase() === name.toLowerCase())

    // Zulip will not mint a bot whose full name an active member already holds.
    const isNameOfHuman = (name: string): boolean => identitiesByName.get(name)?.kind === 'human'

    // As on Zulip, a deactivated member no longer answers to its name.
    const activeIdentityNamed = (name: string): Option.Option<Identity> =>
      Option.filter(
        Option.fromNullishOr(identitiesByName.get(name)),
        (identity) => !deactivatedIdentities.has(identity.id),
      )

    // A plain `@**name**` mention matches the name whatever its case, as
    // Zulip's `full_name__iexact` does.
    const activeIdentityNamedIgnoringCase = (name: string): Option.Option<Identity> =>
      Arr.findFirst(
        [...identitiesByName.values()],
        (identity) =>
          identity.name.toLowerCase() === name.toLowerCase() &&
          !deactivatedIdentities.has(identity.id),
      )

    // Zulip's `name|id` form names a member by id. Given a name, it must be
    // that member's, or Zulip renders no mention.
    const activeIdentityMentioned = (token: string): Option.Option<Identity> => {
      const disambiguated = DISAMBIGUATED.exec(token)
      if (disambiguated === null) return activeIdentityNamedIgnoringCase(token)
      const [, name = '', id = ''] = disambiguated
      return Option.fromNullishOr(identitiesById.get(id)).pipe(
        Option.filter(
          (identity) =>
            (name === '' || identity.name === name) && !deactivatedIdentities.has(identity.id),
        ),
      )
    }

    const mentionOf = (token: string): Option.Option<Mention> =>
      Option.orElse(wildcardMention(token), () =>
        Option.map(activeIdentityMentioned(token), (identity) => Mention.UserMention({ identity })),
      )

    // Who a body mentions, as Zulip renders it: each mention once, in the
    // order written. A name nobody holds mentions nobody.
    const mentionsIn = (body: MessageBodyType): ReadonlyArray<Mention> =>
      Arr.dedupeWith(
        Arr.filterMap(mentionedNames(body), Filter.fromPredicateOption(mentionOf)),
        Equal.equals,
      )

    const refuseDeadMentions = (
      operation: 'post' | 'edit',
      body: MessageBodyType,
    ): Effect.Effect<void, UnresolvedMention> => {
      const tokens = Arr.dedupe(
        Arr.filter(mentionedNames(body), (name) => Option.isNone(mentionOf(name))),
      )
      return Arr.isReadonlyArrayEmpty(tokens)
        ? Effect.void
        : Effect.fail(new UnresolvedMention({ operation, tokens, substrate: 'memory' }))
    }

    // With no strategy wired, an explicit `acquire` is the only way to bind:
    // use whatever is already bound, and refuse otherwise.
    const bindOnDemand: Effect.Effect<AcquiredIdentity, BindError> =
      config.bindOnDemand ??
      Ref.get(bound).pipe(
        Effect.flatMap(
          Option.match({
            onNone: (): Effect.Effect<AcquiredIdentity, BindError> =>
              Effect.fail(
                new UnboundEphemeralSession({
                  message:
                    'memoryAdapter: this seat has no identity and no way to obtain one — ' +
                    'the adapter was built without a bind-on-demand strategy.',
                }),
              ),
            onSome: (b) =>
              Effect.succeed({
                identity: b.identity,
                credentials: b.credentials,
                origin: b.origin,
              }),
          }),
        ),
      )

    // The passive read, for `currentIdentity`. Asking who you are is not a
    // declaration that the realm is about to hold state, so this never binds;
    // asking before acquiring stays the caller defect it always was.
    const readBound = (): Effect.Effect<Identity> =>
      Ref.get(bound).pipe(
        Effect.flatMap(
          Option.match({
            onNone: () =>
              Effect.die(
                new Error('memoryAdapter: not acquired — call identity.acquire(name) first'),
              ),
            onSome: (b) => Effect.succeed(b.identity),
          }),
        ),
      )

    // Reading the bound identity for a write. Mirrors the Zulip adapter's
    // `boundHttp`: reaching for it IS the declaration that state is about to
    // be held on this seat's behalf, so an unbound seat binds rather than
    // asserting a prior acquire.
    // Consulted on EVERY write, not only when nothing is bound — see the Zulip
    // adapter's `boundHttp` for why. "Is something bound?" and "may THIS caller
    // use it?" differ exactly when it matters, and only the binder knows the
    // second.
    const requireBound = (): Effect.Effect<Identity, BindError> =>
      bindOnDemand.pipe(Effect.map((acquired) => acquired.identity))

    const registerChannel = (name: string): Effect.Effect<ChannelRef, Schema.SchemaError> =>
      Effect.gen(function* () {
        const existing = channelsByName.get(name)
        if (existing !== undefined) return existing
        const id = yield* decodeChannelId(String(yield* allocId(nextChannelId))).pipe(Effect.orDie)
        const channelName = yield* decodeChannelName(name)
        const ref: ChannelRef = { id, name: channelName, permalink: synthChannelPermalink(id) }
        channelsById.set(id, ref)
        channelsByName.set(name, ref)
        messagesByChannel.set(id, [])
        return ref
      })

    // Effect-returning channel resolution shared by publisher.post and the
    // history readers: channels are addressed by name, so an unregistered name
    // is a typed UnknownChannel. post surfaces it directly; the history readers
    // map it into a HistoryError to match their port signature (and the Zulip
    // adapter).
    const resolveChannel = (name: ChannelName): Effect.Effect<ChannelRef, UnknownChannel> => {
      const existing = channelsByName.get(name)
      return existing === undefined
        ? Effect.fail(new UnknownChannel({ channel: name, substrate: 'memory' }))
        : Effect.succeed(existing)
    }

    // The bucket is created alongside the channel in registerChannel, so a
    // resolved ref whose bucket is missing is an invariant violation (a defect).
    const bucketOf = (channel: ChannelRef): Effect.Effect<StoredMessage[]> => {
      const bucket = messagesByChannel.get(channel.id)
      return bucket === undefined
        ? Effect.die(new Error(`memoryAdapter: missing message bucket for channel ${channel.name}`))
        : Effect.succeed(bucket)
    }

    const resolveBucket = (name: ChannelName): Effect.Effect<StoredMessage[], UnknownChannel> =>
      resolveChannel(name).pipe(Effect.flatMap(bucketOf))

    const identity: IdentityPort = {
      currentIdentity: () => readBound(),
      credentialRejected: () => Effect.succeed(false),
      acquire: (name) =>
        Ref.get(bound).pipe(
          Effect.flatMap(
            Option.match({
              onSome: (b) =>
                b.acquiredName === name
                  ? Effect.succeed<AcquiredIdentity>(b)
                  : Effect.die(
                      new Error(
                        `memoryAdapter: already bound to ${b.acquiredName} — release() before acquiring ${name}`,
                      ),
                    ),
              onNone: (): Effect.Effect<AcquiredIdentity, UnknownIdentity | IdentityError> =>
                allowlist !== undefined && !allowlist.has(name)
                  ? Effect.fail(new UnknownIdentity({ botName: name, substrate: 'memory' }))
                  : isCaseVariantOfExisting(name) || isNameOfHuman(name)
                    ? Effect.fail(
                        new IdentityError({
                          operation: 'acquire',
                          cause: new Error(
                            `'${name}' is already held by, or differs only by case from, an existing member`,
                          ),
                          transient: false,
                        }),
                      )
                    : // `name` is a validated non-empty BotName, so DisplayName
                      // decode inside registerIdentity cannot fail — orDie the
                      // (impossible) SchemaError out of acquire's typed channel.
                      registerIdentity(name, selfKind).pipe(
                        Effect.orDie,
                        Effect.flatMap(({ identity: ident, origin }) =>
                          allocId(nextCredentialsId).pipe(
                            Effect.flatMap((credId) => {
                              const credentials: Credentials = {
                                substrate: 'memory',
                                identityId: ident.id,
                                token: `memory-credential-${credId}`,
                              }
                              const acquired: Binding = {
                                acquiredName: name,
                                identity: ident,
                                credentials,
                                origin,
                              }
                              // Atomic check-then-set: claim the slot only if
                              // still free, otherwise honour the winner. Loses
                              // a counter id under contention, never the bind.
                              return Ref.modify(
                                bound,
                                (current): [AcquiredIdentity, Option.Option<Binding>] =>
                                  Option.match(current, {
                                    onNone: () => [acquired, Option.some(acquired)],
                                    onSome: (winner) => [winner, current],
                                  }),
                              ).pipe(
                                Effect.tap((winner) =>
                                  winner === acquired
                                    ? Effect.all(
                                        [
                                          Ref.update(
                                            subscriptions,
                                            HashSet.add<SubKey>(MENTIONS_KEY),
                                          ),
                                          // As on Zulip, acquiring a deactivated agent's name reactivates it.
                                          Effect.sync(() => deactivatedIdentities.delete(ident.id)),
                                        ],
                                        { discard: true },
                                      )
                                    : Effect.void,
                                ),
                              )
                            }),
                          ),
                        ),
                      ),
            }),
          ),
        ),
      release: (opts) =>
        Ref.getAndSet(bound, Option.none()).pipe(
          Effect.flatMap(
            Option.match({
              onNone: () => Effect.void,
              onSome: (b) =>
                opts?.persistent === true
                  ? Effect.void
                  : // As on Zulip, an ephemeral release deactivates the agent.
                    deactivateAgent(b.identity),
            }),
          ),
        ),
      resolve: (name) => Effect.sync(() => activeIdentityNamed(name)),
    }

    const buildRef = (
      id: string,
      channel: ChannelRef,
      thread: PostOpts['thread'],
    ): Effect.Effect<MessageRef> =>
      // `id` is a monotonic counter stringified, never empty — orDie the
      // (impossible) SchemaError to keep post's typed channel intact.
      decodeMessageId(id).pipe(
        Effect.orDie,
        Effect.map((messageId) =>
          thread === undefined
            ? {
                id: messageId,
                channel,
                thread: Option.none(),
                permalink: synthMessagePermalink(channel.id, messageId),
              }
            : {
                id: messageId,
                channel,
                thread: Option.some({
                  name: thread,
                  resolved: isThreadResolved(channel.id, thread),
                  permalink: synthTopicPermalink(channel.id, thread),
                }),
                permalink: synthMessagePermalink(channel.id, messageId, thread),
              },
        ),
      )

    const deliver = (
      sender: Identity,
      channelRef: ChannelRef,
      body: MessageBodyType,
      thread: PostOpts['thread'],
    ): Effect.Effect<MessageRef> =>
      Effect.gen(function* () {
        const bucket = yield* bucketOf(channelRef)
        const id = String(yield* allocId(nextMessageId))
        const ref = yield* buildRef(id, channelRef, thread)
        // The timestamp counter is a monotonic clock-derived value, always
        // non-negative — orDie the (impossible) SchemaError.
        const ts = yield* decodeTimestamp(yield* allocId(nextTs)).pipe(Effect.orDie)
        const stored: StoredMessage = { ref, sender, body, ts, mentions: mentionsIn(body) }
        bucket.push(stored)
        messagesById.set(id, stored)
        yield* fanOutToSeats((seat) => seat.onPost(stored))
        return ref
      })

    const collectReactions = (messageId: string): ReadonlyArray<Reaction> => {
      const byEmoji = reactionsByMessage.get(messageId)
      if (byEmoji === undefined) return []
      const out: Reaction[] = []
      for (const [emoji, reactors] of byEmoji) {
        const by: Identity[] = []
        for (const reactorId of reactors) {
          const ident = identitiesById.get(reactorId)
          if (ident !== undefined) by.push(ident)
        }
        if (by.length > 0) out.push({ emoji, by })
      }
      return out
    }

    const requireStoredMessage = (
      operation: 'react' | 'unreact',
      messageId: string,
    ): Effect.Effect<void, PublisherError> =>
      messagesById.has(messageId)
        ? Effect.void
        : Effect.fail(
            new PublisherError({
              operation,
              cause: new Error(`memoryAdapter: no message ${messageId} to ${operation}`),
            }),
          )

    const reactionsForMessage = (messageId: string): Map<Emoji, Set<string>> => {
      const existing = reactionsByMessage.get(messageId)
      if (existing !== undefined) return existing
      const created = new Map<Emoji, Set<string>>()
      reactionsByMessage.set(messageId, created)
      return created
    }

    // Resolution is tracked as a status separate from the thread name (the name
    // never encodes it), surfaced on reads via ObservedThread.resolved.
    // Idempotent — re-setting the same state is a no-op. A flip posts into the
    // thread the notice Zulip's Notification Bot posts. Mirrors the Zulip
    // adapter's "no messages in the thread → PublisherError" so the contract
    // holds across both substrates; an unknown channel likewise has no such
    // thread and surfaces the same failure.
    const setThreadResolved = (
      channel: ChannelName,
      thread: ThreadName,
      resolved: boolean,
    ): Effect.Effect<void, BindError | PublisherError> => {
      const operation = resolved ? 'resolveThread' : 'unresolveThread'
      return Effect.gen(function* () {
        const self = yield* requireBound()
        const channelRef = yield* resolveChannel(channel).pipe(
          Effect.mapError((cause): PublisherError => new PublisherError({ operation, cause })),
        )
        const bucket = messagesByChannel.get(channelRef.id) ?? []
        const hasThread = bucket.some((m) => Option.exists(m.ref.thread, (t) => t.name === thread))
        if (!hasThread) {
          return yield* new PublisherError({
            operation,
            cause: new Error(
              `memoryAdapter: no thread '${thread}' in ${channelRef.name} to ${
                resolved ? 'resolve' : 'unresolve'
              }`,
            ),
          })
        }
        if (isThreadResolved(channelRef.id, thread) === resolved) return
        const resolvedNames = resolvedThreadsByChannel.get(channelRef.id) ?? new Set<string>()
        if (resolved) resolvedNames.add(thread)
        else resolvedNames.delete(thread)
        if (resolvedNames.size > 0) resolvedThreadsByChannel.set(channelRef.id, resolvedNames)
        else resolvedThreadsByChannel.delete(channelRef.id)
        // A known display name and id make the body non-empty — orDie the
        // (impossible) SchemaError.
        const notice = yield* decodeMessageBody(
          `@_**${self.name}|${self.id}** has marked this topic as ${resolved ? 'resolved' : 'unresolved'}.`,
        ).pipe(Effect.orDie)
        yield* deliver(notificationBot, channelRef, notice, thread)
      })
    }

    // A real peer implementation, not a stub: the description round-trips
    // verbatim through `directory.channelDescription`, and the two ways a
    // substrate can fail to store one are both reproduced so the contract has
    // something to assert on either side. `'length'` is this substrate's own
    // cap (see MemoryAdapterConfig.channelDescriptionLimit); `'format'` mirrors
    // the fact that a substrate may be unable to hold a multi-line description
    // — Zulip rewrites newlines to spaces, so refusing them keeps "what you
    // read back is what you wrote" true on both substrates instead of only
    // this one. Idempotent: writing the text already stored changes nothing.
    const setChannelDescription = (
      channel: ChannelName,
      description: Option.Option<ChannelDescription>,
    ): Effect.Effect<void, BindError | UnknownChannel | ChannelDescriptionRejected> =>
      requireBound().pipe(
        Effect.flatMap(() => resolveChannel(channel)),
        Effect.flatMap((channelRef) =>
          Option.match(description, {
            onNone: () =>
              Effect.sync(() => {
                descriptionsByChannel.delete(channelRef.id)
              }),
            onSome: (text) =>
              text.length > descriptionLimit
                ? Effect.fail(
                    new ChannelDescriptionRejected({
                      channel: channelRef.name,
                      substrate: 'memory',
                      constraint: 'length',
                      detail: `description is too long (limit: ${descriptionLimit} characters, got ${text.length})`,
                    }),
                  )
                : text.includes('\n')
                  ? Effect.fail(
                      new ChannelDescriptionRejected({
                        channel: channelRef.name,
                        substrate: 'memory',
                        constraint: 'format',
                        detail: 'description must be a single line — newlines are not stored',
                      }),
                    )
                  : Effect.sync(() => {
                      descriptionsByChannel.set(channelRef.id, text)
                    }),
          }),
        ),
      )

    const publisher: MessagePublisher = {
      // Posting before acquire is an invariant violation (a defect via
      // requireBound's die); an unknown channel is the one typed failure.
      post: (channel, body, opts) =>
        Effect.gen(function* () {
          const self = yield* requireBound()
          const channelRef = yield* resolveChannel(channel)
          yield* refuseOverlongBody('post', body)
          yield* refuseDeadMentions('post', body)
          const thread =
            opts?.thread === undefined
              ? undefined
              : yield* decodeThreadName(opts.thread.slice(0, threadNameLimit)).pipe(Effect.orDie)
          return yield* deliver(self, channelRef, body, thread)
        }),
      // Editing before acquire is an invariant violation (a defect via
      // requireBound's die); editing a message the store has never seen
      // is a non-fatal domain failure surfaced as a typed PublisherError,
      // mirroring the Zulip adapter's PATCH-on-unknown-id → PublisherError.
      edit: (message, body) =>
        Effect.gen(function* () {
          const self = yield* requireBound()
          yield* refuseOverlongBody('edit', body)
          const stored = messagesById.get(message.id)
          if (stored === undefined) {
            return yield* new PublisherError({
              operation: 'edit',
              cause: new Error(`memoryAdapter: no message ${message.id} to edit`),
            })
          }
          if (stored.sender.id !== self.id) {
            return yield* new MessageEditRefused({
              reason: 'not-original-sender',
              cause: new Error(`memoryAdapter: message ${message.id} was sent by someone else`),
            })
          }
          yield* refuseDeadMentions('edit', body)
          const updated: StoredMessage = { ...stored, body, mentions: mentionsIn(body) }
          messagesById.set(message.id, updated)
          const bucket = messagesByChannel.get(stored.ref.channel.id)
          if (bucket !== undefined) {
            const idx = bucket.indexOf(stored)
            if (idx !== -1) bucket[idx] = updated
          }
        }),
      // The in-memory store has no realm-wide editing switch to turn off, so
      // editing is always available — the honest answer for a substrate whose
      // only edit refusals are per-message.
      editingAvailable: () => Effect.succeed(true),
      react: (message, emoji) =>
        Effect.gen(function* () {
          const self = yield* requireBound()
          yield* requireStoredMessage('react', message.id)
          const byEmoji = reactionsForMessage(message.id)
          const reactors = byEmoji.get(emoji) ?? new Set<string>()
          if (reactors.has(self.id)) {
            return yield* new PublisherError({
              operation: 'react',
              cause: new Error(`memoryAdapter: already reacted ${emoji} on message ${message.id}`),
            })
          }
          reactors.add(self.id)
          byEmoji.set(emoji, reactors)
          yield* fanOutToSeats((seat) => seat.onReaction(message.id, 'reaction-added', emoji, self))
        }),
      unreact: (message, emoji) =>
        Effect.gen(function* () {
          const self = yield* requireBound()
          yield* requireStoredMessage('unreact', message.id)
          const byEmoji = reactionsByMessage.get(message.id)
          const reactors = byEmoji?.get(emoji)
          if (reactors === undefined || !reactors.has(self.id)) {
            return yield* new PublisherError({
              operation: 'unreact',
              cause: new Error(`memoryAdapter: no ${emoji} reaction to remove on ${message.id}`),
            })
          }
          reactors.delete(self.id)
          if (reactors.size === 0) byEmoji?.delete(emoji)
          yield* fanOutToSeats((seat) =>
            seat.onReaction(message.id, 'reaction-removed', emoji, self),
          )
        }),
      resolveThread: (channel, thread) => setThreadResolved(channel, thread, true),
      unresolveThread: (channel, thread) => setThreadResolved(channel, thread, false),
      setChannelDescription,
    }

    // Channels are addressed by name, so subscription keys use `ChannelName` —
    // the same value the subscription target carries and that a stored
    // message's observation exposes as `ref.channel.name`.
    const MENTIONS_KEY = { kind: 'mentions' as const }
    const channelSubKey = (channelName: ChannelName) => ({ kind: 'channel' as const, channelName })
    const threadSubKey = (channelName: ChannelName, threadName: string) => ({
      kind: 'thread' as const,
      channelName,
      threadName,
    })
    const newTopicsSubKey = (channelName: ChannelName) => ({
      kind: 'newTopics' as const,
      channelName,
    })
    type SubKey =
      | typeof MENTIONS_KEY
      | ReturnType<typeof channelSubKey>
      | ReturnType<typeof threadSubKey>
      | ReturnType<typeof newTopicsSubKey>
    const subscriptionKey = (target: SubscriptionTarget): SubKey => {
      if (target === 'mentions') return MENTIONS_KEY
      if (Predicate.hasProperty(target, 'kind')) return newTopicsSubKey(target.channel)
      if (Predicate.hasProperty(target, 'thread'))
        return threadSubKey(target.channel, target.thread)
      return channelSubKey(target)
    }

    // Any narrow over a channel holds the realm's one subscription row for it.
    const holdsChannel = (subs: HashSet.HashSet<SubKey>, channelName: ChannelName): boolean =>
      HashSet.some(
        subs,
        (key) => Predicate.hasProperty(key, 'channelName') && key.channelName === channelName,
      )

    const subscriptions = yield* Ref.make(HashSet.empty<SubKey>())
    const seenTopicsByChannel = new Map<string, Set<string>>()

    // Events posted while no Stream subscription is active accumulate in
    // `eventQueue`; the next `events()` subscription drains it (FIFO) before
    // installing its own emit hook. This preserves the "subscribe → post →
    // events() observes the post" contract for callers that subscribe first
    // and consume later. `activeEmit` holds the live emit hook (or none);
    // dispatch reads it then routes. Both are construction-time state — the
    // pending events an unbounded `Queue`, the live hook a `Ref`.
    const eventQueue = yield* Queue.unbounded<InboundEvent>()
    const activeEmit = yield* Ref.make(Option.none<Emit>())

    const dispatchEvent = (event: InboundEvent): Effect.Effect<void> =>
      Ref.get(activeEmit).pipe(
        Effect.flatMap(
          Option.match({
            onSome: (emit) => Effect.sync(() => emit(event)),
            onNone: () => Queue.offer(eventQueue, event).pipe(Effect.asVoid),
          }),
        ),
      )

    const matchesStaticSub = (stored: StoredMessage): Effect.Effect<boolean> =>
      Effect.all([Ref.get(bound), Ref.get(subscriptions)]).pipe(
        Effect.map(([current, subs]) => {
          if (HashSet.has(subs, channelSubKey(stored.ref.channel.name))) return true
          const thread = stored.ref.thread
          if (
            Option.isSome(thread) &&
            HashSet.has(subs, threadSubKey(stored.ref.channel.name, thread.value.name))
          ) {
            return true
          }
          if (HashSet.has(subs, MENTIONS_KEY) && Option.isSome(current)) {
            const me = current.value.identity
            if (
              notifiesIdentity(stored.mentions, me.id, holdsChannel(subs, stored.ref.channel.name))
            )
              return true
          }
          return false
        }),
      )

    const deliverableForPost = (stored: StoredMessage): Effect.Effect<boolean> =>
      Effect.all([matchesStaticSub(stored), Ref.get(subscriptions)]).pipe(
        Effect.map(([matches, subs]) => {
          const thread = stored.ref.thread
          if (
            Option.isSome(thread) &&
            HashSet.has(subs, newTopicsSubKey(stored.ref.channel.name))
          ) {
            const seen = seenTopicsByChannel.get(stored.ref.channel.id) ?? new Set<string>()
            if (!seen.has(thread.value.name)) {
              seen.add(thread.value.name)
              seenTopicsByChannel.set(stored.ref.channel.id, seen)
              return true
            }
          }
          return matches
        }),
      )

    const fanOutOnPost = (stored: StoredMessage): Effect.Effect<void> =>
      Effect.gen(function* () {
        if (!(yield* deliverableForPost(stored))) return
        const portMessage = toMessage(withThreadResolution(stored), collectReactions(stored.ref.id))
        yield* dispatchEvent({ kind: 'message-posted', message: portMessage })
        const current = yield* Ref.get(bound)
        if (Option.isSome(current)) {
          const me = current.value.identity
          if (mentionsIdentity(stored.mentions, me.id)) {
            yield* dispatchEvent({
              kind: 'mention-received',
              message: portMessage,
              mentions: portMessage.mentions,
            })
          }
        }
      })

    const fanOutOnReaction = (
      messageId: string,
      kind: 'reaction-added' | 'reaction-removed',
      emoji: Emoji,
      by: Identity,
    ): Effect.Effect<void> => {
      const stored = messagesById.get(messageId)
      if (stored === undefined) return Effect.void
      return matchesStaticSub(stored).pipe(
        Effect.flatMap((matches) =>
          matches ? dispatchEvent({ kind, target: stored.ref, emoji, by }) : Effect.void,
        ),
      )
    }

    yield* Effect.sync(() => seats.add({ onPost: fanOutOnPost, onReaction: fanOutOnReaction }))

    const inbox: MessageInbox = {
      // Declaring interest BINDS, in step with the Zulip adapter (comms-g5zh.2
      // / .3): a subscription is state the realm holds on the agent's behalf,
      // and the event queue that delivers against it is registered under the
      // same principal.
      //
      // This adapter holds no realm, so nothing here would break if it skipped
      // the bind — which is exactly why it must not. Every rig that boots the
      // server against this adapter would then exercise a seam that differs
      // from the one that ships, and a seat that cannot bind would look
      // perfectly healthy in tests while receiving nothing in production. That
      // divergence is the failure comms-hsym recorded, not a saving.
      subscribe: (target) =>
        requireBound().pipe(
          Effect.andThen(Ref.update(subscriptions, HashSet.add(subscriptionKey(target)))),
        ),
      // A whole channel takes every narrow in it with it, as the realm's single
      // row per channel does in the Zulip adapter.
      unsubscribe: (target) =>
        requireBound().pipe(
          Effect.andThen(
            Ref.update(
              subscriptions,
              Predicate.isString(target) && target !== 'mentions'
                ? HashSet.filter(
                    (key) =>
                      !Predicate.hasProperty(key, 'channelName') || key.channelName !== target,
                  )
                : HashSet.remove(subscriptionKey(target)),
            ),
          ),
        ),
      // Mirrors the realm's answer: a subscription row names a CHANNEL, so
      // every narrow over a channel reads back as that channel and `mentions`
      // (which is not a subscription at all) reads back as nothing. Collapsing
      // here rather than in the caller keeps the two substrates answering the
      // same question.
      subscriptions: () =>
        requireBound().pipe(
          Effect.andThen(Ref.get(subscriptions)),
          Effect.map((keys) =>
            Arr.dedupe(
              Arr.filterMap(Arr.fromIterable(keys), (key) =>
                key.kind === 'mentions' ? Result.failVoid : Result.succeed(key.channelName),
              ),
            ),
          ),
        ),
      events: () =>
        Stream.callback<InboundEvent>((emit) =>
          Effect.acquireRelease(
            Effect.gen(function* () {
              // Drain anything dispatched while no subscription was active.
              const queued = yield* Queue.clear(eventQueue)
              for (const ev of queued) Queue.offerUnsafe(emit, ev)
              const cb: Emit = (event) => {
                Queue.offerUnsafe(emit, event)
              }
              yield* Ref.set(activeEmit, Option.some(cb))
              return cb
            }),
            // Relinquish the slot on scope close, only if we still own it.
            (cb) =>
              Ref.update(activeEmit, (current) =>
                Option.exists(current, (live) => live === cb) ? Option.none() : current,
              ),
          ),
        ),
      /**
       * The in-memory realm has no administrator and no settings to flip —
       * `editingAvailable` is a constant `true` here — so there is nothing
       * to observe. An empty Stream is the port's sanctioned answer for a
       * substrate that cannot report settings changes: a consumer sees
       * nothing and keeps the state it sampled at boot.
       */
      settingsChanges: () => Stream.empty,
      // A read, so it never binds — the state a read touches belongs to
      // whoever wrote it. Reaching here unbound stays a caller defect.
      replay: (since: TimestampType) =>
        Effect.all([readBound(), Ref.get(subscriptions)]).pipe(
          Effect.map(([me, subs]) => {
            const ordered: StoredMessage[] = []
            for (const bucket of messagesByChannel.values()) {
              for (const stored of bucket) {
                if (stored.ts < since) continue
                ordered.push(stored)
              }
            }
            const sorted = Arr.sort(
              ordered,
              Order.mapInput(Order.Number, (m: StoredMessage) => m.ts),
            )
            const out: InboundEvent[] = []
            for (const stored of sorted) {
              const portMessage = toMessage(
                withThreadResolution(stored),
                collectReactions(stored.ref.id),
              )
              out.push({ kind: 'message-posted', message: portMessage })
              if (
                notifiesIdentity(
                  stored.mentions,
                  me.id,
                  holdsChannel(subs, stored.ref.channel.name),
                )
              ) {
                out.push({
                  kind: 'mention-received',
                  message: portMessage,
                  mentions: portMessage.mentions,
                })
              }
            }
            return out
          }),
        ),
    }

    const applyLimit = (
      messages: ReadonlyArray<StoredMessage>,
      limit: number | undefined,
    ): ReadonlyArray<StoredMessage> =>
      limit === undefined ? messages : Arr.takeRight(messages, limit)

    const projectStored = (stored: StoredMessage): Message =>
      toMessage(withThreadResolution(stored), collectReactions(stored.ref.id))

    const history: HistoryReader = {
      // An unknown channel is a non-fatal domain failure on the typed E
      // channel (HistoryError wrapping UnknownChannel), not a defect —
      // resolveBucket fails with UnknownChannel and mapError tags it,
      // mirroring the Zulip adapter's readChannel/readThread.
      readChannel: (channel, range) =>
        resolveBucket(channel).pipe(
          Effect.map((bucket) => {
            const filtered = bucket.filter(inRange(range))
            return applyLimit(filtered, range.limit).map(projectStored)
          }),
          Effect.mapError((cause) => new HistoryError({ operation: 'readChannel', cause })),
        ),
      readThread: (channel, threadName, range) =>
        resolveBucket(channel).pipe(
          Effect.map((bucket) => {
            const filtered = bucket
              .filter((m) => Option.exists(m.ref.thread, (t) => t.name === threadName))
              .filter(inRange(range ?? {}))
            return applyLimit(filtered, range?.limit).map(projectStored)
          }),
          Effect.mapError((cause) => new HistoryError({ operation: 'readThread', cause })),
        ),
      recentThreads: (sender, opts) =>
        Effect.sync(() => {
          const limit = opts?.limit ?? 10
          const collected: StoredMessage[] = []
          for (const bucket of messagesByChannel.values()) {
            for (const stored of bucket) {
              if (stored.sender.id === sender && Option.isSome(stored.ref.thread)) {
                collected.push(stored)
              }
            }
          }
          const bySender = Arr.sort(
            collected,
            Order.flip(Order.mapInput(Order.Number, (m: StoredMessage) => m.ts)),
          )
          const threadKey = (channel: string, thread: string) => ({ channel, thread })
          let seen = HashMap.empty<ReturnType<typeof threadKey>, StoredMessage>()
          for (const msg of bySender) {
            const thread = msg.ref.thread
            if (Option.isNone(thread)) continue
            const key = threadKey(msg.ref.channel.name, thread.value.name)
            if (!HashMap.has(seen, key)) seen = HashMap.set(seen, key, msg)
            if (HashMap.size(seen) >= limit) break
          }
          const threads: RecentThread[] = []
          for (const msg of HashMap.values(seen)) {
            const thread = msg.ref.thread
            if (Option.isNone(thread)) continue
            threads.push({
              channel: msg.ref.channel.name,
              thread: thread.value.name,
              lastPostTs: msg.ts,
              lastPostBody: msg.body,
            })
          }
          return Arr.sort(
            threads,
            Order.flip(Order.mapInput(Order.Number, (t: RecentThread) => t.lastPostTs)),
          )
        }),
      messagePermalink: (id, hint) =>
        Effect.sync(() => {
          if (hint !== undefined) {
            return Option.fromNullishOr(channelsByName.get(hint.channel)).pipe(
              Option.map((channel) => synthMessagePermalink(channel.id, id, hint.thread)),
            )
          }
          const stored = messagesById.get(id)
          return stored === undefined
            ? Option.none<MessagePermalink>()
            : Option.some(stored.ref.permalink)
        }),
    }

    const activeMembersOfKind = (kind: IdentityKind): ReadonlyArray<Identity> =>
      [...identitiesById.values()].filter(
        (i) => i.kind === kind && !deactivatedIdentities.has(i.id),
      )

    const directory: Directory = {
      listAgents: () => Effect.succeed(activeMembersOfKind('agent')),
      listHumans: () => Effect.succeed(activeMembersOfKind('human')),
      listChannels: () => Effect.succeed([...channelsById.values()]),
      channelDescription: (channel) =>
        resolveChannel(channel).pipe(
          Effect.map((channelRef) =>
            Option.fromNullishOr(descriptionsByChannel.get(channelRef.id)),
          ),
        ),
      presence: (target) =>
        Effect.succeed(
          target.kind === 'agent' ? 'unknown' : (presenceByIdentity.get(target.id) ?? 'offline'),
        ),
    }

    // seed* expose the registration Effects directly: a malformed name
    // surfaces as a typed SchemaError in the E channel, run by the caller.
    const seedChannel = (name: string): Effect.Effect<ChannelRef, Schema.SchemaError> =>
      registerChannel(name)
    const seedAgent = (name: string): Effect.Effect<Identity, Schema.SchemaError> =>
      registerIdentity(name, 'agent').pipe(Effect.map((registered) => registered.identity))
    const seedHuman = (name: string): Effect.Effect<Identity, Schema.SchemaError> =>
      registerIdentity(name, 'human').pipe(Effect.map((registered) => registered.identity))
    const deactivateAgent = (agent: Identity): Effect.Effect<void> =>
      Effect.sync(() => {
        deactivatedIdentities.add(agent.id)
      })
    const setPresence = (
      human: Identity,
      presence: Exclude<Presence, 'unknown'>,
    ): Effect.Effect<void> =>
      Effect.sync(() => {
        presenceByIdentity.set(human.id, presence)
      })

    // Authored by `peer`, not the bound self: mirrors publisher.post's store +
    // fan-out path but stamps `sender: peer` and skips requireBound. The
    // monotonic `nextTs` counter already yields a distinct ts per message, so
    // memory reports `Duration.zero` granularity below — no spacing needed.
    const peerPost = (
      peer: Identity,
      channel: ChannelName,
      body: MessageBodyType,
      opts?: PostOpts,
    ): Effect.Effect<MessageRef, UnknownChannel> =>
      resolveChannel(channel).pipe(
        Effect.flatMap((channelRef) => deliver(peer, channelRef, body, opts?.thread)),
      )

    return {
      // Memory's `ts` is a monotonic counter, so any two posts already differ —
      // no real-time spacing is needed for distinct timestamps.
      capabilities: { timestampGranularity: Duration.zero },
      identity,
      publisher,
      inbox,
      history,
      directory,
      seedChannel,
      seedAgent,
      seedHuman,
      deactivateAgent,
      setPresence,
      peerPost,
      newSeat: (seatConfig = {}) => memorySeat(realm, seatConfig),
    }
  })
