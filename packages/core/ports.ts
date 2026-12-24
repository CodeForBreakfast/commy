/**
 * Hexagonal port definitions for agent communications.
 *
 * The core holds these interfaces; substrate-specific work
 * lives in driven adapters that implement them, and Claude-Code-specific
 * work lives in driving adapters that expose them as MCP tools.
 *
 * Cross-cutting properties (trust model, persistence, cross-machine reach,
 * human↔agent parity) are constraints on adapter implementations, not
 * ports.
 */

import { Data, type Duration, type Effect, Match, type Option, Schema, type Stream } from 'effect'

import { messageOf } from './messageOf.ts'

/** Opaque stable handle for a realm user (bot or human). */
export const IdentityIdSchema = Schema.NonEmptyString.pipe(Schema.brand('IdentityId'))
export type IdentityId = typeof IdentityIdSchema.Type
export const decodeIdentityId = Schema.decodeUnknownEffect(IdentityIdSchema)

/** Opaque stable handle for a channel-shaped substrate object. */
export const ChannelIdSchema = Schema.NonEmptyString.pipe(Schema.brand('ChannelId'))
export type ChannelId = typeof ChannelIdSchema.Type
export const decodeChannelId = Schema.decodeUnknownEffect(ChannelIdSchema)

/** Substrate-facing channel label. Used in narrows / send-to addressing. */
export const ChannelNameSchema = Schema.NonEmptyString.pipe(Schema.brand('ChannelName'))
export type ChannelName = typeof ChannelNameSchema.Type
export const decodeChannelName = Schema.decodeUnknownEffect(ChannelNameSchema)

/** Opaque stable handle for a single posted message. */
export const MessageIdSchema = Schema.NonEmptyString.pipe(Schema.brand('MessageId'))
export type MessageId = typeof MessageIdSchema.Type
export const decodeMessageId = Schema.decodeUnknownEffect(MessageIdSchema)

/** Topic / thread label. Threads have no separate id on substrates like Zulip. */
export const ThreadNameSchema = Schema.NonEmptyString.pipe(Schema.brand('ThreadName'))
export type ThreadName = typeof ThreadNameSchema.Type
export const decodeThreadName = Schema.decodeUnknownEffect(ThreadNameSchema)

/**
 * Ready-to-click substrate permalinks, one brand per ref granularity so a
 * builder can't hand a message URL where a thread URL belongs. Branded at the
 * single construction site — the adapter's permalink builders — from strings
 * whose exact format is substrate-private.
 */
export const ChannelPermalinkSchema = Schema.NonEmptyString.pipe(Schema.brand('ChannelPermalink'))
export type ChannelPermalink = typeof ChannelPermalinkSchema.Type

export const ThreadPermalinkSchema = Schema.NonEmptyString.pipe(Schema.brand('ThreadPermalink'))
export type ThreadPermalink = typeof ThreadPermalinkSchema.Type

export const MessagePermalinkSchema = Schema.NonEmptyString.pipe(Schema.brand('MessagePermalink'))
export type MessagePermalink = typeof MessagePermalinkSchema.Type

/** A finite number of zero or more, such as a count of seconds. */
export const NonNegativeFiniteSchema = Schema.Finite.check(Schema.isGreaterThanOrEqualTo(0))

/** Wall-clock timestamp in epoch seconds. Branded to keep counts/ids out. */
export const TimestampSchema = NonNegativeFiniteSchema.pipe(Schema.brand('Timestamp'))
export type Timestamp = typeof TimestampSchema.Type
export const decodeTimestamp = Schema.decodeUnknownEffect(TimestampSchema)

/**
 * Message body text. Non-empty. Adapters mint via `decodeMessageBody` at the
 * parse boundary; driving adapters mint at the MCP args boundary.
 */
export const MessageBodySchema = Schema.NonEmptyString.pipe(Schema.brand('MessageBody'))
export type MessageBody = typeof MessageBodySchema.Type
export const decodeMessageBody = Schema.decodeUnknownEffect(MessageBodySchema)

/**
 * A channel's standing self-description — the text a stranger reads to learn
 * what the channel is for, distinct from any message posted in it.
 *
 * Non-empty, because "has no description" is modelled as an absent `Option`
 * and needs no second spelling. A channel nobody has described and a channel
 * described as `""` are not two states a substrate can tell apart (Zulip
 * stores an undescribed stream as `description = ""`), so admitting
 * `Some("")` alongside `None` would be a distinction the port could express
 * but never read back. Clearing a description is `None`; the empty string is
 * simply not a description.
 *
 * Deliberately carries no length or format constraint. Substrates cap and
 * shape descriptions differently; a substrate that rejects a value it cannot
 * store says so through `ChannelDescriptionRejected`, so the limit stays the
 * adapter's fact rather than a constant baked into core.
 */
export const ChannelDescriptionSchema = Schema.NonEmptyString.pipe(
  Schema.brand('ChannelDescription'),
)
export type ChannelDescription = typeof ChannelDescriptionSchema.Type
export const decodeChannelDescription = Schema.decodeUnknownEffect(ChannelDescriptionSchema)

/**
 * User-surface display name for an identity (bot or human). Non-empty.
 * Adapters mint at the parse boundary (e.g. from Zulip's `full_name`).
 */
export const DisplayNameSchema = Schema.NonEmptyString.pipe(Schema.brand('DisplayName'))
export type DisplayName = typeof DisplayNameSchema.Type
export const decodeDisplayName = Schema.decodeUnknownEffect(DisplayNameSchema)

/** Substrate-facing name of a named group of identities. */
export const GroupNameSchema = Schema.NonEmptyString.pipe(Schema.brand('GroupName'))
export type GroupName = typeof GroupNameSchema.Type
export const decodeGroupName = Schema.decodeUnknownEffect(GroupNameSchema)

/**
 * Identity name to acquire on the substrate. Brand carries the invariant
 * "this value came through a known mint point" — either `composeBotName`
 * (ephemeral path) or `parseBotName` (env-var path). Without the brand,
 * a bare string from any source could flow into `IdentityPort.acquire`
 * unchecked.
 *
 * The type lives in core (not bootstrap) because `IdentityPort.acquire`
 * needs it in its signature and core cannot import from the plugin layer.
 * The mint points stay in bootstrap.ts.
 */
export const BotNameSchema = Schema.NonEmptyString.pipe(Schema.brand('BotName'))
export type BotName = typeof BotNameSchema.Type
export const decodeBotName = Schema.decodeUnknownEffect(BotNameSchema)

/**
 * Emoji shortcode as the substrate accepts it (no surrounding colons —
 * `smile`, not `:smile:`). The brand carries the local invariant "we ran
 * our validator"; the substrate may still reject downstream.
 *
 * Bare shortcode invariant: a non-empty string with neither a leading nor a
 * trailing colon (`smile`, not `:smile:`). Single-character shortcodes and
 * embedded whitespace/newlines are accepted — the substrate may still reject
 * the shortcode downstream. `[\s\S]` (not `.`) so the "no trailing colon"
 * tail anchors past embedded newlines.
 */
export const EmojiSchema = Schema.NonEmptyString.check(
  Schema.isPattern(/^[^:](?:[\s\S]*[^:])?$/),
).pipe(Schema.brand('Emoji'))
export type Emoji = typeof EmojiSchema.Type
export const decodeEmoji = Schema.decodeUnknownEffect(EmojiSchema)

/**
 * Opaque handle to a file the realm holds. Issued by
 * {@link AttachmentStore.uploadFile} and accepted back by
 * {@link AttachmentStore.downloadFile}; nobody above the adapter constructs,
 * parses, or reasons about one — it is carried verbatim from wherever it was
 * read (a message body, a prior upload) to wherever it is spent.
 *
 * Deliberately unvalidated beyond non-emptiness. Every substrate addresses its
 * uploads differently — Zulip by a realm-relative `/user_uploads/...` path —
 * and that shape is the adapter's invariant to mint and check, not the port's
 * to know. The adapter decodes this handle into its own addressing type on the
 * way in, so a handle the substrate never issued fails there rather than
 * being pre-judged by a core that cannot know the rule.
 */
export const AttachmentRefSchema = Schema.NonEmptyString.pipe(Schema.brand('AttachmentRef'))
export type AttachmentRef = typeof AttachmentRefSchema.Type
export const decodeAttachmentRef = Schema.decodeUnknownEffect(AttachmentRefSchema)

/**
 * Synchronous brand decoders for test fixtures.
 *
 * In test setup a fixed literal that fails to decode is a programmer
 * error, so `Schema.decodeSync`'s throw is the legitimate fatal case —
 * fixtures need not thread a SchemaError through Effect. Production code
 * uses the Effect-returning `decode*` decoders above, not these.
 */
export const decodeIdentityIdSync = Schema.decodeSync(IdentityIdSchema)
export const decodeChannelIdSync = Schema.decodeSync(ChannelIdSchema)
export const decodeChannelNameSync = Schema.decodeSync(ChannelNameSchema)
export const decodeMessageIdSync = Schema.decodeSync(MessageIdSchema)
export const decodeThreadNameSync = Schema.decodeSync(ThreadNameSchema)
export const decodeTimestampSync = Schema.decodeSync(TimestampSchema)
export const decodeMessageBodySync = Schema.decodeSync(MessageBodySchema)
export const decodeChannelDescriptionSync = Schema.decodeSync(ChannelDescriptionSchema)
export const decodeDisplayNameSync = Schema.decodeSync(DisplayNameSchema)
export const decodeBotNameSync = Schema.decodeSync(BotNameSchema)
export const decodeEmojiSync = Schema.decodeSync(EmojiSchema)
export const decodeGroupNameSync = Schema.decodeSync(GroupNameSchema)
export const decodeAttachmentRefSync = Schema.decodeSync(AttachmentRefSchema)

/** `unknown` is a sender the realm could not place; it is never assumed to be a person. */
export type IdentityKind = 'human' | 'agent' | 'unknown'

export interface Identity {
  /** Stable, branded handle. Adapters mint via `decodeIdentityId` at the parse boundary. */
  readonly id: IdentityId
  /** Display name. User-surface (mention autocomplete, message authorship). */
  readonly name: DisplayName
  readonly kind: IdentityKind
}

/**
 * The channel facet of an observation — a channel the substrate handed back,
 * carrying its stable id and a ready-to-click permalink so a caller never
 * hand-assembles one. Only ever produced as an observation (a message's
 * channel, or a `Directory.listChannels` entry), so its permalink is always
 * available — hence required, not optional. Addressing a channel (post,
 * read, subscribe) is by `ChannelName` alone; a `ChannelRef` is what the
 * substrate returns, never what a caller supplies.
 */
export const ChannelRefSchema = Schema.Struct({
  id: ChannelIdSchema,
  name: ChannelNameSchema,
  permalink: ChannelPermalinkSchema,
})
export type ChannelRef = typeof ChannelRefSchema.Type

/**
 * The thread facet of an observed message: a topic name paired with a
 * ready-to-click permalink and its resolution status. Only ever produced as
 * `MessageRef.thread` for a message the substrate handed back, so its permalink
 * is always available — hence required, not optional. An address target (a
 * message reconstructed from an id with no observation) carries
 * `MessageRef.thread: Option.none()`.
 *
 * `resolved` is observable state, not an address input: whether the substrate
 * reports this thread resolved (mark it via `MessagePublisher.resolveThread`,
 * clear it via `unresolveThread`). The `name` never encodes resolution — any
 * substrate-side marker (Zulip's ✔-prefixed topic) is stripped behind the
 * adapter seam so the port sees a clean name plus this flag. Required so every
 * producer states it explicitly rather than defaulting an absent value.
 */
export const ObservedThreadSchema = Schema.Struct({
  name: ThreadNameSchema,
  resolved: Schema.Boolean,
  permalink: ThreadPermalinkSchema,
})
export type ObservedThread = typeof ObservedThreadSchema.Type

/**
 * An observed message the substrate handed back: its stable id, its
 * observation `ChannelRef`, the `ObservedThread` it was seen in (`none` for
 * top-level messages), and a ready-to-click `MessagePermalink`. Only ever
 * produced as an observation, so the permalink is always available — hence
 * required, not optional. Addressing a message (react, edit, reply) is by a
 * bare id; the address-reconstruction path fills the observation facets with
 * transparent placeholders until the message-address split (comms-e6yi)
 * drops them from an address entirely.
 */
export const MessageRefSchema = Schema.Struct({
  id: MessageIdSchema,
  channel: ChannelRefSchema,
  thread: Schema.Option(ObservedThreadSchema),
  permalink: MessagePermalinkSchema,
})
export type MessageRef = typeof MessageRefSchema.Type

/**
 * Aggregated reaction state on a message, grouped by emoji. `by` lists
 * the identities who have reacted with that emoji. Adapters resolve
 * identities against the same directory used for `Message.sender` and
 * `Message.mentions`; unresolved reactors are surfaced with a synthetic
 * Identity so the count stays accurate.
 */
export interface Reaction {
  readonly emoji: Emoji
  readonly by: ReadonlyArray<Identity>
}

/**
 * Who a message notified. Not every mention names a user: substrates also let
 * a message address a whole audience at once (Zulip's `@**all**` /
 * `@**channel**` / `@**topic**`, Discord's `@everyone` / `@here`) or a named
 * group. Those are the highest-consequence mentions on a substrate — they wake
 * everyone — and an `Identity` cannot represent one, so this is a union rather
 * than an identity list.
 *
 * The audience variants carry no payload because the audience *is* the
 * information: the four Zulip channel wildcards all address the same set, so
 * preserving which token was typed would be substrate trivia the port has no
 * use for. Adapters map their own spellings onto these.
 */
export type Mention = Data.TaggedEnum<{
  UserMention: { readonly identity: Identity }
  /** Everyone subscribed to the channel the message was posted in. */
  ChannelWildcardMention: Record<never, never>
  /** Everyone participating in the thread the message was posted in. */
  TopicWildcardMention: Record<never, never>
  GroupMention: { readonly name: GroupName }
}>
export const Mention = Data.taggedEnum<Mention>()

/** The mentions of a known set of identities, in order. */
export const userMentions = (identities: ReadonlyArray<Identity>): ReadonlyArray<Mention> =>
  identities.map((identity) => Mention.UserMention({ identity }))

/**
 * Whether `identity` was notified by these mentions.
 *
 * A channel or topic wildcard notifies everyone in the audience, so any
 * recipient observing the message was mentioned by it. A group mention is
 * deliberately *not* a match: membership is not on the message and commy does
 * not resolve it, so claiming a match would be a guess — and inventing a
 * mention nobody made is the failure mode the code-span carve-out exists to
 * prevent. Reading the substrate's own delivery signal (comms-l1i8) removes
 * the guess entirely.
 */
export const mentionsIdentity = (mentions: ReadonlyArray<Mention>, identity: IdentityId): boolean =>
  mentions.some(
    Mention.$match({
      UserMention: (m) => m.identity.id === identity,
      ChannelWildcardMention: () => true,
      TopicWildcardMention: () => true,
      GroupMention: () => false,
    }),
  )

/** The individually-named identities among these mentions, in order. */
export const mentionedIdentities = (mentions: ReadonlyArray<Mention>): ReadonlyArray<Identity> =>
  mentions.filter(Mention.$is('UserMention')).map((m) => m.identity)

/**
 * Whether these mentions notify the identity, given whether it holds the
 * message's channel. A wildcard notifies the channel's subscribers, as on
 * Zulip, so outside the channel only a mention by name reaches it.
 */
export const notifiesIdentity = (
  mentions: ReadonlyArray<Mention>,
  identity: IdentityId,
  holdsChannel: boolean,
): boolean =>
  holdsChannel
    ? mentionsIdentity(mentions, identity)
    : mentionedIdentities(mentions).some((m) => m.id === identity)

export interface Message {
  readonly ref: MessageRef
  readonly sender: Identity
  readonly body: MessageBody
  readonly ts: Timestamp
  readonly mentions: ReadonlyArray<Mention>
  readonly reactions: ReadonlyArray<Reaction>
}

export interface Range {
  /** Inclusive lower bound. Omit for "start of history". */
  readonly since?: Timestamp
  /** Inclusive upper bound. Omit for "up to now". */
  readonly until?: Timestamp
  /** Hard cap on returned messages. Adapters may return fewer. */
  readonly limit?: number
}

/**
 * Who a post mentions is whatever mention markup its `body` carries (Zulip's
 * `@**name**`), as the substrate renders it; `Message.mentions` reports that.
 */
export interface PostOpts {
  /** Named conversation slice; adapter does find-or-create. */
  readonly thread?: ThreadName
  /** Best-effort in-thread reply. Adapters without an in-thread reply primitive may quote-block or drop. */
  readonly replyTo?: MessageRef
}

/**
 * `'unknown'` is distinct from `'offline'`: offline means the substrate
 * reports the identity as not present, whereas unknown means presence is
 * unknowable for that identity. Bots fall here — Zulip presence is human-only
 * by design (see the Zulip adapter), so an agent has no presence to read.
 */
export type Presence = 'online' | 'idle' | 'offline' | 'unknown'

/**
 * Mentions are not a target: a bot always receives its own, with nothing to
 * subscribe to and no way to opt out.
 */
export type SubscriptionTarget = ChannelName | ThreadSubscription | NewTopicsInChannelSubscription

export interface ThreadSubscription {
  readonly channel: ChannelName
  readonly thread: ThreadName
}

/**
 * "Deliver the first message of every new topic in this channel, exactly
 * once per topic." Used by project-concierge agents: fresh enquiries land
 * as new topics in `#<project>` and surface once; subsequent replies in
 * the same topic do not reach this narrow (the universal sticky-engagement
 * rule auto-subscribes the participant to the thread on first post/react,
 * so follow-on conversation flows via the thread subscription instead).
 *
 * "First message" is adapter-private bookkeeping — there is no port-level
 * seen-topics state. Adapters surface a topic exactly once per adapter
 * instance lifetime; persistence across restarts is not guaranteed, the
 * first message after restart may re-fire. A missed message that arrives late
 * and was sent before any the topic has surfaced is a first message too.
 *
 * Messages without a topic (Memory adapter posts with `thread: undefined`)
 * do not surface via this narrow — "new topic" presupposes a topic name.
 */
export interface NewTopicsInChannelSubscription {
  readonly kind: 'new-topics-in-channel'
  readonly channel: ChannelName
}

export type InboundEvent =
  | {
      readonly kind: 'message-posted'
      readonly message: Message
      /**
       * Set when the event was synthesised by the substrate's gap-replay path
       * (e.g. Zulip events-queue expiry recovery) rather than
       * observed live. Downstream renderers surface this as a `replayed`
       * attribute on the channel block so consumers can tell a backfilled
       * message from a fresh one. Absent means live.
       */
      readonly replayed?: boolean
    }
  | {
      readonly kind: 'mention-received'
      readonly message: Message
      readonly mentions: ReadonlyArray<Mention>
      readonly replayed?: boolean
    }
  | {
      readonly kind: 'reaction-added'
      readonly target: MessageRef
      readonly emoji: Emoji
      readonly by: Identity
    }
  | {
      readonly kind: 'reaction-removed'
      readonly target: MessageRef
      readonly emoji: Emoji
      readonly by: Identity
    }

/**
 * Realm-wide settings a consumer's own capability surface depends on.
 *
 * Deliberately NOT a member of {@link InboundEvent}. Every `InboundEvent`
 * variant carries a message and an originating identity, and consumers
 * are total over that union — the event pump's `originatorId`,
 * `identitiesIn` and `renderEvent`, the narrow-set filter, and the
 * memory adapter all rely on it. A settings change has no message, no
 * channel and no author, so admitting one to the union would make every
 * one of those partial and force each to answer what a non-conversational
 * event means. It travels on its own stream instead
 * ({@link MessageInbox.settingsChanges}), and must never be rendered to
 * a consumer as a conversational event.
 */
export interface RealmSettings {
  /**
   * Mirrors {@link MessagePublisher.editingAvailable} — the realm-wide
   * message-editing switch as of this change.
   */
  readonly editingAvailable: boolean
}

/**
 * Opaque substrate-specific credential blob. Each adapter publishes the
 * keys it populates (Zulip: `email`+`apiKey`; Memory: synthesised
 * marker fields). Callers persist the blob if they need to reconstruct
 * an adapter later — they never read the keys themselves.
 */
export type Credentials = Readonly<Record<string, string>>

/**
 * Whether an acquire brought an identity into existence or bound to one that
 * was already there.
 *
 * The substrate answers this as a by-product of acquiring — Zulip's acquire is
 * a lookup that mints on miss — so a caller reads the answer rather than
 * inferring one from local state. That matters because the alternative
 * inferences are all wrong in a way that shows up only in production: "no
 * subscriptions yet" cannot tell a never-seeded bot from one that deliberately
 * unsubscribed from everything, and "no local state file" cannot tell a fresh
 * seat from one whose state was pruned.
 *
 * `minted` is the one moment a seat first exists, and it is what bootstrap
 * hangs off: `COMMY_SUBSCRIBE` seeds a seat's subscriptions there and nowhere
 * else, because from that point the bot owns them.
 */
export type IdentityOrigin = 'minted' | 'existing'

export interface AcquiredIdentity {
  readonly credentials: Credentials
  readonly identity: Identity
  readonly origin: IdentityOrigin
}

/**
 * Caller-supplied intent for `IdentityPort.release`. `persistent` flags an
 * identity meant to outlive the session — pinned via `COMMY_BOT_NAME`
 * rather than minted as an ephemeral `cc-*` seat. Substrates that deactivate
 * on release (Zulip) skip deactivation for a persistent identity, so it
 * stays active between sessions. Omitted / `false` is the ephemeral
 * default: deactivate as usual.
 */
export interface ReleaseOpts {
  readonly persistent?: boolean
}

/**
 * Stateful per-instance lifecycle:
 *
 *     new ZulipAdapter(config)   → unauthenticated
 *     adapter.acquire(name)      → adapter holds creds for that bot
 *     adapter.publisher.post(…)  → operates as that bot
 *     adapter.release()          → drops creds, substrate-appropriate
 *                                  cleanup; back to unauthenticated.
 *
 * `acquire` is idempotent for the same name within an instance — repeat
 * calls return the existing binding. Calling `acquire(other-name)` on
 * an already-bound adapter throws; the caller must `release` first or
 * use a fresh adapter instance.
 *
 * `release` is a no-op on an already-unauthenticated adapter.
 */
export interface IdentityPort {
  /**
   * The identity this adapter is currently bound to. The Effect dies
   * with a defect when the adapter has not acquired an identity — that's
   * a programmer error, not a typed failure.
   */
  currentIdentity(): Effect.Effect<Identity, never>
  /**
   * Whether the realm has refused the bound credential as invalid since this
   * adapter bound it. Passive: reads what earlier calls already learned and
   * never touches the realm or mints. A rejected credential stays rejected
   * until `release()` and a fresh `acquire`, because nothing else replaces
   * it. Always `false` on a substrate with no credentials to invalidate, and
   * `false` before any bind.
   */
  credentialRejected(): Effect.Effect<boolean, never>
  /**
   * Bind the adapter to an identity with the given display name. Per
   * substrate:
   *   - Memory: registers the identity in-process (always succeeds,
   *     unless configured with a strict allowlist).
   *   - Zulip: looks up an existing bot by full_name authenticated as
   *     the configured minter user; on hit regenerates its API key,
   *     on miss mints a new bot. Returned bot is owned by the minter.
   *   - Discord (forward-compat): looks up `name` in a pre-provisioned
   *     credentials cache and fails with `UnknownIdentity` on miss —
   *     the Discord substrate does not permit runtime account creation.
   */
  acquire(name: BotName): Effect.Effect<AcquiredIdentity, UnknownIdentity | IdentityError>
  /**
   * Release the bound identity. An ephemeral release deactivates the
   * agent, so it stops resolving and drops out of `listAgents`; a
   * persistent release leaves it active. Zulip and Memory both do this;
   * Discord no-ops. The deactivation is best-effort. Idempotent —
   * calling on an unauthenticated adapter is a no-op, never fails.
   *
   * Pass `{ persistent: true }` for an `COMMY_BOT_NAME`-pinned
   * identity so the substrate skips deactivation. Omitted / `false`
   * is the ephemeral default and deactivates as usual.
   */
  release(opts?: ReleaseOpts): Effect.Effect<void, never>
  resolve(name: string): Effect.Effect<Option.Option<Identity>, IdentityError>
}

export interface MessagePublisher {
  /**
   * Publish a message to a channel as the bound identity. Fails with a typed
   * `UnknownChannel` when the substrate has no such channel (pre-flighted so
   * Zulip cannot silently swallow it — see the class doc), a typed
   * `UnresolvedMention` when the body carries a mention token no identity
   * resolves (pre-flighted for the same reason — the substrate would post it
   * and notify nobody), and a `PublisherError` wrapping any other substrate
   * failure. A body the substrate cannot store whole fails with a typed
   * `MessageRejected` rather than landing clipped. Calling before
   * `identity.acquire` is a defect, not a typed failure.
   *
   * `opts.thread` names a thread by its clean name — resolution is never
   * encoded in the name (see `ObservedThreadSchema`). A post into a **resolved**
   * thread **appends to it and leaves it resolved**, and the returned
   * `MessageRef` reports `thread.resolved: true`. `post` never mutates thread
   * state: a caller who wants a reply to re-open the thread calls
   * `unresolveThread` itself. The alternative — auto-unresolving on post —
   * would bury a state mutation in the substrate's hottest write path and make
   * `post` partially failable (message lands, unresolve doesn't).
   *
   * Where a substrate expresses resolution by *renaming* the thread (Zulip's
   * ✔-prefixed topic) and creates threads implicitly on write, an adapter MUST
   * address the thread's current substrate form rather than the clean name, or
   * it will mint a sibling thread and split the conversation at the resolve.
   * When both forms exist, the adapter resolves the ambiguity the same way
   * `HistoryReader.readThread` does, so post and read can never disagree about
   * which thread a name means.
   */
  post(
    channel: ChannelName,
    body: MessageBody,
    opts?: PostOpts,
  ): Effect.Effect<
    MessageRef,
    BindError | UnknownChannel | UnresolvedMention | MessageRejected | PublisherError
  >
  /**
   * Replace the body of an existing message attributed to the bound
   * identity. Adapters target the substrate's in-place edit primitive
   * (Zulip's PATCH /messages/{id}); substrates without one MAY surface
   * a substrate-shaped error. Edits do not emit InboundEvents — the
   * port surfaces the new body via history.readChannel only.
   *
   * Fails with a typed `MessageEditRefused` when the substrate refuses the
   * edit for a structural reason the caller can act on (edit-window expired,
   * or the bound identity is not the original sender — see the class doc),
   * so a caller distinguishes "re-post, never editable from here" from a
   * transient `PublisherError` it should retry.
   */
  edit(
    message: MessageRef,
    body: MessageBody,
  ): Effect.Effect<
    void,
    BindError | UnresolvedMention | MessageRejected | MessageEditRefused | PublisherError
  >
  /**
   * Whether the substrate permits `edit` at all *right now*, for anyone —
   * the realm-wide switch behind `MessageEditRefused`'s `editing-disabled`
   * reason, not the per-message walls. A substrate with no such switch
   * answers `true`.
   *
   * Deliberately a verb rather than a field on `Capabilities`: this is a
   * setting an administrator flips at runtime, so any value a caller holds
   * is a sample with an age, not a static fact about the substrate. Callers
   * that need a durable answer must decide how long a sample stays good —
   * a driving adapter gating its tool surface samples once at connect and
   * accepts a stale answer until it reconnects, which is why the
   * `editing-disabled` arm of {@link MessageEditRefused} remains the
   * backstop and is not made redundant by this verb.
   *
   * Answering may cost a substrate round-trip, so callers sample it
   * deliberately rather than per-operation.
   */
  editingAvailable(): Effect.Effect<boolean, PublisherError>
  react(message: MessageRef, emoji: Emoji): Effect.Effect<void, BindError | PublisherError>
  unreact(message: MessageRef, emoji: Emoji): Effect.Effect<void, BindError | PublisherError>
  /**
   * Mark a thread resolved / clear its resolved status across the whole thread,
   * addressed by `channel` + plain thread `name` (never a resolution-encoded
   * form — the paired verbs, mirroring `react`/`unreact`, carry the direction).
   * Idempotent: a thread already in the requested state is a no-op with no
   * substrate write. A flip makes the substrate post a notice into the thread,
   * sent by the substrate rather than the caller and naming the caller, and a
   * subscriber receives it as a `message-posted` whose `ObservedThread.resolved`
   * carries the new status. A substrate failure (including a thread the
   * substrate has no messages for) surfaces as a typed `PublisherError`;
   * calling before `identity.acquire` is a defect, not a typed failure.
   *
   * **Occupied-name semantics — these verbs MERGE.** Where a substrate expresses
   * resolution by renaming (see `post` above), a thread can exist in *both*
   * forms at once: a realm forked by a write that addressed the clean name of a
   * resolved thread holds a resolved half and a bare-name sibling. Flipping such
   * a thread renames one form onto a name the other already occupies. That is
   * defined, not a collision: the two halves **merge into a single thread under
   * the target name**, ordered by the substrate's message order — i.e. send
   * order, a chronological interleave of the halves rather than one block
   * appended after the other. No message is dropped, duplicated or reordered,
   * and the source form ceases to exist.
   *
   * The consequence worth naming: `unresolveThread` **is the repair** for a
   * thread already forked this way — one call rejoins it with its chronology
   * intact. Adapters MUST NOT guard against the occupied name, and callers MAY
   * rely on the merge. (Verified against a real Zulip realm in
   * `realm.live.test.ts` — `propagate_mode: change_all` onto an existing topic.
   * A substrate that instead errored, refused, or clobbered on an occupied name
   * would fail that assertion, which is the point of pinning it.)
   */
  resolveThread(
    channel: ChannelName,
    thread: ThreadName,
  ): Effect.Effect<void, BindError | PublisherError>
  unresolveThread(
    channel: ChannelName,
    thread: ThreadName,
  ): Effect.Effect<void, BindError | PublisherError>
  /**
   * Set a channel's standing description, or clear it with `Option.none()`.
   * Addressed by `ChannelName` like every other write. Idempotent: writing the
   * description a channel already carries is a no-op with no substrate write,
   * and clearing an already-absent description is likewise.
   *
   * Like `edit`, this mutates substrate state and emits no InboundEvent — a
   * consumer observes the new text via `Directory.channelDescription`. Reading
   * back what was written is the contract; a substrate that cannot store the
   * value verbatim must reject it rather than silently store a mangled form.
   *
   * `ChannelDescriptionRejected` is that refusal — the substrate's own limits
   * (a length cap, a format restriction) applied at the adapter, carrying
   * enough detail to tell a caller what to change. A caller whose identity
   * lacks permission to edit the channel gets a `PublisherError`, not a
   * defect, so an under-privileged session degrades rather than crashes.
   */
  setChannelDescription(
    channel: ChannelName,
    description: Option.Option<ChannelDescription>,
  ): Effect.Effect<void, BindError | PublisherError | UnknownChannel | ChannelDescriptionRejected>
}

export interface MessageInbox {
  /**
   * Declare interest in a subscription target. When the returned
   * Effect resolves, a subsequent `events()` subscription observes
   * matching events posted from that moment onward — adapters are
   * responsible for completing whatever substrate-level priming is
   * needed before resolving (e.g. Zulip's `POST /register` to open
   * the events queue). Consumers can therefore write
   *
   *     yield* inbox.subscribe(channel)
   *     yield* publisher.post(channel, "hello")
   *     yield* Stream.runForEach(inbox.events(), handle)
   *
   * and trust that the post will be observable on the stream.
   */
  /**
   * Declaring interest writes realm state under the agent's own principal —
   * a subscription row, and the event queue that delivers against it — so
   * these carry {@link BindError} for the same reason the write verbs do.
   * A seat that cannot bind is refused rather than silently falling back to
   * a shared principal, which would leave it reading a surface that is not
   * its own.
   */
  subscribe(target: SubscriptionTarget): Effect.Effect<void, BindError | InboxError>
  /**
   * Unsubscribing a whole channel drops every narrow in it, topics and
   * new-topics included, so no post in that channel reaches the seat
   * afterwards except one that mentions it.
   */
  unsubscribe(target: SubscriptionTarget): Effect.Effect<void, BindError | InboxError>
  /**
   * The channels the realm currently delivers to this seat, read back from the
   * subscription rows written under its own principal.
   *
   * This is what makes a seat's subscriptions survive a restart without the
   * plugin keeping its own copy of them: on the way up, a seat asks the realm
   * what it is subscribed to rather than replaying what it once asked for.
   * Reading it binds — the answer is per-member state, so there is no answer
   * before the seat has a principal, and an unbound seat's honest answer is not
   * "nothing" but "there is no seat yet".
   *
   * CHANNELS ONLY, and that ceiling is the substrate's rather than ours: a
   * subscription row names a channel, so a seat that only wants one topic in a
   * channel and a seat that wants the whole channel are indistinguishable here.
   * Narrowing below a channel stays with the caller.
   */
  subscriptions(): Effect.Effect<ReadonlyArray<ChannelName>, BindError | InboxError>
  /**
   * Effect-native Stream of inbound events. Adapters drive this from
   * their substrate's event mechanism (Zulip's events queue, Discord
   * gateway, etc.). The Stream is infinite — consumers cancel by
   * interrupting the surrounding fiber. The error channel is `never`:
   * recoverable substrate hiccups (rate limits, queue expiry, network
   * blips) are absorbed inside the producer via internal `Schedule`
   * retry; consumers see only successfully-decoded events.
   */
  events(): Stream.Stream<InboundEvent>
  /**
   * Stream of realm-wide setting changes that affect a consumer's own
   * capability surface — see {@link RealmSettings} for why these travel
   * separately from `events()` rather than joining `InboundEvent`.
   *
   * Emits only on an observed change, never an initial value: a consumer
   * samples the opening state itself (`editingAvailable`) and uses this
   * to stay current. Like `events()` the Stream is infinite with a
   * `never` error channel; substrates that cannot observe settings
   * changes return an empty Stream, and a consumer that sees nothing
   * degrades to the boot-time sample rather than breaking.
   */
  settingsChanges(): Stream.Stream<RealmSettings>
  /**
   * Backfill messages newer than the given timestamp. Used at session
   * start to recover messages missed while offline.
   */
  replay(since: Timestamp): Effect.Effect<ReadonlyArray<InboundEvent>, InboxError>
}

export interface RecentThread {
  readonly channel: ChannelName
  readonly thread: ThreadName
  readonly lastPostTs: Timestamp
  readonly lastPostBody: MessageBody
}

export interface HistoryReader {
  readChannel(
    channel: ChannelName,
    range: Range,
  ): Effect.Effect<ReadonlyArray<Message>, HistoryError>
  readThread(
    channel: ChannelName,
    threadName: ThreadName,
    range?: Range,
  ): Effect.Effect<ReadonlyArray<Message>, HistoryError>
  recentThreads(
    sender: IdentityId,
    opts?: { limit?: number },
  ): Effect.Effect<ReadonlyArray<RecentThread>, HistoryError>
  /**
   * Resolve a clickable substrate permalink for a message id —
   * the id-only case where the caller doesn't hold a ref. URL construction
   * stays in the adapter. With a `hint` the adapter resolves the channel and
   * builds the link from channel + topic + id without locating the message;
   * without one it locates the message by id. `None` when the message cannot
   * be resolved (no hint and no such message).
   */
  messagePermalink(
    id: MessageId,
    hint?: { readonly channel: ChannelName; readonly thread?: ThreadName },
  ): Effect.Effect<Option.Option<MessagePermalink>, HistoryError>
}

/**
 * Failure surface for the Effect-returning `Directory` reads. The Zulip
 * adapter mints this when the backing substrate call fails, carrying the
 * underlying error as `cause`; the in-memory adapter produces it only for an `acquire` that Zulip would refuse.
 * `operation` names the port method that failed.
 */
export class DirectoryError extends Data.TaggedError('DirectoryError')<{
  readonly operation:
    | 'presence'
    | 'listAgents'
    | 'listHumans'
    | 'listChannels'
    | 'channelDescription'
  readonly cause: unknown
}> {
  override get message(): string {
    return messageOf(this.cause)
  }
}

export interface Directory {
  listAgents(): Effect.Effect<ReadonlyArray<Identity>, DirectoryError>
  listHumans(): Effect.Effect<ReadonlyArray<Identity>, DirectoryError>
  listChannels(): Effect.Effect<ReadonlyArray<ChannelRef>, DirectoryError>
  /**
   * A channel's standing description, or `None` when nobody has set one (and
   * on a substrate with no notion of a channel description at all). Read
   * fresh, addressed by name, and deliberately kept off `ChannelRef`: a
   * `ChannelRef` is an observation facet carried by every `MessageRef`, so
   * folding mutable channel metadata into it would stamp each observed message
   * with a point-in-time copy of state that has nothing to do with that
   * message. A channel the substrate has no record of fails with
   * `UnknownChannel` rather than collapsing into `None`, keeping "no such
   * channel" distinct from "channel with nothing said about it".
   */
  channelDescription(
    channel: ChannelName,
  ): Effect.Effect<Option.Option<ChannelDescription>, DirectoryError | UnknownChannel>
  /**
   * The presence read recovers the "user has no presence record → offline"
   * case declaratively at the adapter and surfaces any other substrate
   * failure as a typed `DirectoryError`.
   */
  presence(identity: Identity): Effect.Effect<Presence, DirectoryError>
}

/**
 * Static, substrate-derived properties of an adapter's message-ordering
 * model that a consumer must adapt to. Not behaviour — these are facts about
 * the substrate the ports can't make uniform, surfaced so the same code
 * (tests and production) reads them rather than branching on a substrate name.
 * Deliberately minimal: one field per real consumer, never a junk drawer of
 * substrate flags.
 */
export interface Capabilities {
  /**
   * The smallest real-time gap between two `post`s that the substrate will
   * stamp with distinct `Timestamp`s — the resolution of the ordering model.
   * Memory keys `ts` off a monotonic counter so any two posts differ
   * (`Duration.zero`); Zulip stamps integer epoch seconds, so posts inside the
   * same second collide (`Duration.seconds(1)`). The gap-replay watermark
   * dedups on `ts`, so "`ts` is not a unique key below this resolution" is
   * knowledge production consults, not only a test concern — a caller that
   * needs two posts distinguishable by `ts` must space them by at least this.
   */
  readonly timestampGranularity: Duration.Duration
}

/**
 * Aggregate exposed by a driven adapter. Driving adapters depend on
 * this shape, never on substrate-specific extensions.
 */
export interface AgentComms {
  readonly capabilities: Capabilities
  readonly identity: IdentityPort
  readonly publisher: MessagePublisher
  readonly inbox: MessageInbox
  readonly history: HistoryReader
  readonly directory: Directory
}

/**
 * Failure of `IdentityPort.acquire` when the substrate cannot bind the
 * given name — Discord with no pre-provisioned entry, or a Memory
 * adapter configured with a strict allowlist that excludes it. Tagged
 * so callers can `Effect.catchTag('UnknownIdentity', ...)` it apart
 * from a generic `IdentityError`.
 */
export class UnknownIdentity extends Data.TaggedError('UnknownIdentity')<{
  readonly botName: string
  readonly substrate: string
}> {
  override get message(): string {
    return `acquire(${this.botName}) failed — ${this.substrate} substrate has no entry for that name and cannot mint one`
  }
}

/**
 * Failure of `MessagePublisher.post` when the substrate has no record of the
 * target channel. Adapters surface this instead of letting the substrate
 * handle the failure silently — Zulip in particular routes "channel doesn't
 * exist" to Notification Bot DMs while returning a success-shaped response to
 * the caller, so the caller would otherwise see no error at all. Tagged so the
 * MCP edge and callers can discriminate it from a generic `PublisherError`.
 */
export class UnknownChannel extends Data.TaggedError('UnknownChannel')<{
  readonly channel: ChannelName
  readonly substrate: string
}> {
  override get message(): string {
    return `post(${this.channel}) failed — ${this.substrate} substrate has no channel by that name`
  }
}

/**
 * Refusal of `MessagePublisher.setChannelDescription` when the substrate
 * cannot store the given text as written. Adapters surface this instead of
 * storing a mangled form, so a caller never has to read back what it wrote to
 * discover the substrate quietly changed it.
 *
 * `constraint` classifies the refusal without core learning any substrate's
 * numbers or syntax: `'length'` for a text longer than the substrate stores,
 * `'format'` for characters it cannot represent (Zulip rewrites newlines in a
 * stream description, so the adapter refuses them rather than let the write
 * round-trip differently than it went in). `detail` carries the adapter's own
 * explanation, including the actual limit, for a caller to show a human.
 * Tagged so the MCP edge can report a fixable input apart from a substrate
 * outage or a permission failure, both of which stay `PublisherError`.
 */
export class ChannelDescriptionRejected extends Data.TaggedError('ChannelDescriptionRejected')<{
  readonly channel: ChannelName
  readonly substrate: string
  readonly constraint: 'length' | 'format'
  readonly detail: string
}> {
  override get message(): string {
    return `setChannelDescription(${this.channel}) failed — ${this.substrate} rejected the description: ${this.detail}`
  }
}

/**
 * Refusal of `MessagePublisher.post` or `edit` when the substrate cannot store
 * the body whole. A substrate that clips an over-long body and reports success
 * leaves the sender believing the whole message landed, so adapters refuse
 * instead. `detail` carries the adapter's own explanation, including the actual
 * limit, for a caller to show a human. Tagged so the MCP edge can report a
 * fixable input apart from a substrate outage, which stays `PublisherError`.
 */
export class MessageRejected extends Data.TaggedError('MessageRejected')<{
  readonly operation: 'post' | 'edit'
  readonly substrate: string
  readonly detail: string
}> {
  override get message(): string {
    return `${this.operation} failed — ${this.substrate} rejected the message: ${this.detail}`
  }
}

/**
 * Failure of a `MessagePublisher` write whose body carries a mention token that
 * resolves to no known identity — a stale `@**Full Name**` the substrate would
 * post verbatim and notify nobody for. Surfaced instead of delivering silence,
 * for the same reason as `UnknownChannel`: the substrate accepts the write and
 * the sender sees success, so the dead mention is invisible without this. Only
 * tokens the substrate would actually render as mentions count — a dead form
 * inside a code span is literal text, not a failed delivery, and does not
 * trigger it. `tokens` lists the unresolved forms so the caller can fix the
 * name. Tagged so the MCP edge and callers discriminate it from a generic
 * `PublisherError`.
 */
export class UnresolvedMention extends Data.TaggedError('UnresolvedMention')<{
  readonly operation: 'post' | 'edit'
  readonly tokens: ReadonlyArray<string>
  readonly substrate: string
}> {
  override get message(): string {
    return `${this.operation} failed — ${this.substrate} substrate has no identity for mention ${this.tokens
      .map((t) => `@**${t}**`)
      .join(
        ', ',
      )}; the message would notify nobody. Fix the name or list_agents/list_humans to find the live form.`
  }
}

/**
 * A content edit the substrate refused for a structural reason the caller can
 * act on, surfaced by `edit` distinct from a transient `PublisherError` so a
 * caller can tell "this message can never be edited from here, re-post" apart
 * from "the substrate hiccuped, retry".
 *
 * Zulip walls a content edit three ways, and commy can fix none from code:
 *  - `editing-disabled`: the realm has `allow_message_editing` off, so no
 *    message on it is editable by anyone. Zulip checks this wall first, so on
 *    such a realm it is the only wall any caller ever meets.
 *  - `window-expired`: the realm's `message_content_edit_limit_seconds` has
 *    elapsed since the message was sent. An operator knob on the realm — see
 *    docs/self-hosting.md — not something the substrate widens from code.
 *  - `not-original-sender`: Zulip only lets the original sender edit content.
 *    commy edits as the bound identity, and ephemeral `cc-<8>` identities are
 *    per-session — so a message posted by a previous session's seat can never
 *    be edited by today's seat, at any age. No realm setting changes that.
 *
 * All three walls force the same recovery, which retrying cannot reach: re-post
 * rather than edit. Tagged (like `UnknownChannel`) so the MCP edge and callers
 * discriminate it from a generic `PublisherError`. Zulip returns no
 * distinguishing error code for any of them — only the human message string
 * differs — so the adapter classifies on that string, and any failure it does
 * not recognise stays a `PublisherError` (transient, retryable).
 */
export class MessageEditRefused extends Data.TaggedError('MessageEditRefused')<{
  readonly reason: 'editing-disabled' | 'window-expired' | 'not-original-sender'
  readonly cause: unknown
}> {
  override get message(): string {
    return Match.value(this.reason).pipe(
      Match.when(
        'editing-disabled',
        () =>
          'edit refused: this realm has message editing turned off (allow_message_editing), so no message on it is editable by anyone — re-post instead of editing; neither re-authoring nor waiting helps',
      ),
      Match.when(
        'window-expired',
        () =>
          "edit refused: the realm's message edit-window (message_content_edit_limit_seconds) has passed for this message — re-post instead of editing",
      ),
      Match.when(
        'not-original-sender',
        () =>
          "edit refused: only the original sender may edit this message, and a cross-session ephemeral seat can never edit a prior seat's message at any age — re-post, or ask the original author",
      ),
      Match.exhaustive,
    )
  }
}

/**
 * Failure surface for the Effect-returning `MessagePublisher` writes. The
 * adapter mints this when the backing substrate call fails, carrying the
 * underlying error as `cause`; the in-memory adapter never produces it (its
 * only typed failure is `UnknownChannel`). `operation` names the port method
 * that failed. Mirrors `DirectoryError` so core stays substrate-agnostic.
 */
export class PublisherError extends Data.TaggedError('PublisherError')<{
  readonly operation:
    | 'post'
    | 'edit'
    | 'react'
    | 'unreact'
    | 'resolveThread'
    | 'unresolveThread'
    | 'setChannelDescription'
    | 'editingAvailable'
  readonly cause: unknown
}> {
  override get message(): string {
    return messageOf(this.cause)
  }
}

/**
 * Failure surface for the Effect-returning `IdentityPort` methods. `acquire`
 * surfaces it alongside `UnknownIdentity`; `release` and `resolve` surface it
 * alone. The Zulip adapter mints this when the backing substrate call fails;
 * the in-memory adapter never produces it. Mirrors `DirectoryError`.
 */
export class IdentityError extends Data.TaggedError('IdentityError')<{
  readonly operation: 'acquire' | 'release' | 'resolve'
  readonly cause: unknown
  /**
   * The substrate could not be reached or asked us to wait, so the same call
   * may succeed later without anyone changing anything. False when the
   * substrate answered and refused, which only an operator can fix.
   */
  readonly transient: boolean
}> {
  override get message(): string {
    return messageOf(this.cause)
  }
}

/**
 * Refusal of a write whose seat has no principal and cannot obtain one — the
 * caller reached for a bound credential, which IS the declaration that the
 * realm is about to hold state on its behalf, and the binding could not be
 * made. Raised when an ephemeral session arrives with no usable `session_id`
 * (the driving adapter's only inbound binding for a host that injects
 * nothing), and when no bind-on-demand strategy was wired at all.
 *
 * Tagged rather than a bare `Error` so the MCP edge surfaces the
 * `UnboundEphemeralSession:` discriminator instead of the naked message, and
 * so callers can `Effect.catchTag` it off the write's typed `E` channel. It
 * lives on the port because the write verbs declare it: an untyped die here
 * gave the one host class that can hit it no way to recover.
 */
export class UnboundEphemeralSession extends Data.TaggedError('UnboundEphemeralSession')<{
  readonly message: string
}> {}

/**
 * Failure surface of the bind-on-demand seam every attribution-producing
 * write reaches through. `UnknownIdentity` / `IdentityError` are the binding
 * round-trip's own failures; `UnboundEphemeralSession` is the refusal raised
 * before any round-trip is attempted.
 */
export type BindError = UnknownIdentity | IdentityError | UnboundEphemeralSession

/**
 * Whether a failure came from the bind seam rather than the operation the
 * caller asked for. Adapters that catch broadly on the way out use this to let
 * a bind refusal through untouched: flattening it into a `PublisherError`
 * would hide the one failure the caller can actually act on.
 */
export const isBindError = (cause: unknown): cause is BindError =>
  cause instanceof UnknownIdentity ||
  cause instanceof IdentityError ||
  cause instanceof UnboundEphemeralSession

/**
 * Failure surface for the Effect-returning `MessageInbox` methods other
 * than `events()`, whose error channel is `never`. The Zulip adapter mints
 * this when the backing substrate call fails; the in-memory adapter never
 * produces it.
 */
export class InboxError extends Data.TaggedError('InboxError')<{
  readonly operation: 'subscribe' | 'unsubscribe' | 'replay'
  readonly cause: unknown
}> {
  override get message(): string {
    return messageOf(this.cause)
  }
}

/**
 * Failure surface for the Effect-returning `HistoryReader` reads. An adapter
 * mints this when the backing substrate call fails, and when a read names a
 * channel the substrate does not have.
 */
export class HistoryError extends Data.TaggedError('HistoryError')<{
  readonly operation: 'readChannel' | 'readThread' | 'recentThreads' | 'messagePermalink'
  readonly cause: unknown
}> {
  override get message(): string {
    return messageOf(this.cause)
  }
}

/**
 * Failure surface for the Effect-returning `AttachmentStore` methods. The
 * Zulip adapter mints this when the backing substrate call fails — including
 * when an {@link AttachmentRef} decodes to nothing the realm can address, the
 * check the adapter owns because only it knows the addressing rule.
 *
 * This is what an agent sees when a download or upload fails, so the class
 * name is part of the agent-facing surface: it names the operation that
 * failed, not the substrate it failed on.
 */
export class AttachmentError extends Data.TaggedError('AttachmentError')<{
  readonly operation: 'download' | 'upload'
  readonly cause: unknown
}> {
  override get message(): string {
    return messageOf(this.cause)
  }
}

/**
 * A file read back out of the realm.
 *
 * `filename` comes from the adapter rather than being derived by the caller.
 * A caller that wants to write these bytes down needs a name for them, and the
 * only way to get one from an {@link AttachmentRef} is to assume a shape the
 * handle is not supposed to have.
 */
export interface DownloadedAttachment {
  readonly data: Uint8Array
  readonly contentType: string
  readonly filename: string
}

/** A file the realm now holds, and the two ways to refer to it. */
export interface UploadedAttachment {
  /** Opaque handle to spend on a later {@link AttachmentStore.downloadFile}. */
  readonly ref: AttachmentRef
  readonly filename: string
  /**
   * Ready-to-embed rendering for a message body, in whatever markup the
   * substrate renders attachments with. The adapter builds it because the
   * markup is the substrate's convention; a caller drops it into a body
   * verbatim rather than assembling one from `ref` and `filename`.
   */
  readonly reference: string
}

/**
 * Reading and writing the files a realm holds. Separate from `AgentComms`
 * rather than folded into it: not every substrate carries attachments, and an
 * adapter that cannot should be unable to claim it does.
 */
export interface AttachmentStore {
  downloadFile(ref: AttachmentRef): Effect.Effect<DownloadedAttachment, AttachmentError>
  uploadFile(filename: string, data: Uint8Array): Effect.Effect<UploadedAttachment, AttachmentError>
}

/**
 * A place in one of a substrate's server-side event queues: which queue, and
 * how far this seat drained it.
 *
 * `queueId` is opaque — the substrate issued it, nobody above the adapter
 * parses it, and it exists because a seat cannot rediscover its own queue by
 * asking (docs/agent-experience.md principle 3's event-queue exemption). The
 * ordinal is not opaque, deliberately: the persistence layer enforces that
 * `lastEventId` only ever walks forward within a queue, and a guard cannot be
 * written against a value it may not read.
 */
export interface EventQueuePosition {
  readonly queueId: string
  readonly lastEventId: number
}

/**
 * Resume point for everything a seat hears. `renderings` is a second queue
 * carrying the same messages as the substrate rendered them, for a substrate
 * that never puts both forms on one queue. The two are only useful as a pair,
 * so they are registered, drained and stored together.
 */
export interface EventQueueCursor extends EventQueuePosition {
  readonly renderings: EventQueuePosition
}
