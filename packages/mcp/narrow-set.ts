import type {
  ChannelName,
  IdentityId,
  InboundEvent,
  Message,
  MessageRef,
  ThreadName,
  Timestamp,
} from '@commy/core/ports'
import { mentionsIdentity } from '@commy/core/ports'
import { Array as Arr, HashMap, HashSet, Match, Option } from 'effect'
import type { SubscribeIntent } from './subscribe-parser.ts'

/**
 * Plugin-layer narrow filter for the seat's own event queue.
 *
 * The queue belongs to the seat's binding, so this filters only events the
 * seat's own principal received. The pump tees an event to the MCP host only
 * if at least one narrow intent in this set matches. Empty narrow → no events
 * delivered, matching today's "you only see what you subscribed to" semantics.
 *
 * What remains client-side is what the substrate cannot express: Zulip has no
 * per-topic delivery primitive, so a thread narrow is filtered here rather
 * than declared to the realm. Channel-level intent is realm state — a
 * subscription under the seat's own principal — not a line in this set.
 *
 * Mentions are the one exception to "empty narrow → nothing delivered": a bot
 * always receives its own, with nothing to subscribe to and no way to opt out.
 */
export interface NarrowSet {
  add(intent: SubscribeIntent): void
  remove(intent: SubscribeIntent): void
  has(intent: SubscribeIntent): boolean
  /**
   * A receiving seat always holds an identity: the events queue is registered
   * against the seat's own principal, so an unbound seat owns no queue to poll
   * and produces no events at all (`adapter.ts` `ownerHttp`, `events.ts`'s
   * `UnboundEphemeralSession` idle). `botIdentityId` is therefore required.
   */
  matches(event: InboundEvent, botIdentityId: IdentityId): boolean
  size(): number
  /**
   * Snapshot the current subscription intents (the membership set, not the
   * `seenTopics` first-message ledger). The persistence layer
   * captures this on every mutation so a resumed session restores the exact
   * set it had.
   */
  intents(): ReadonlyArray<SubscribeIntent>
  /**
   * Begin journaling runtime `add`/`remove` deltas so they can be replayed
   * onto a base installed later by {@link load}. Called on a resuming
   * ephemeral seat once the boot-time `COMMY_SUBSCRIBE` base is seeded but
   * before any tool call can mutate — so a subscribe/unsubscribe that races
   * the still-loading restore is captured, not lost.
   *
   * Deltas continue to apply to the live membership immediately (so `matches`
   * is never blacked out during the load); journaling is purely so the base
   * swap in {@link load} can re-apply them on top of the restored set.
   */
  beginBuffering(): void
  /**
   * Install the restored base and drain the delta journal, ending the
   * buffering window. `Some(base)` replaces the membership with the persisted
   * set (a resume — including prior unsubscribes, so a dropped default stays
   * dropped); `None` keeps the current membership (a fresh session — the
   * `COMMY_SUBSCRIBE` base stands as the fallback). Either way the journaled
   * runtime deltas then replay in arrival order, so a pre-restore subscribe
   * survives the swap and a pre-restore unsubscribe of a persisted sub still
   * removes it. Idempotent to re-apply against the live membership because the
   * deltas were also applied directly while buffering.
   */
  load(base: Option.Option<ReadonlyArray<SubscribeIntent>>): void
}

/**
 * Internal key representation. Each key is a plain object, so membership
 * is by structural value equality rather than the JS `===` of a
 * delimiter-joined string. Two distinct `(channel, thread)` pairs whose
 * names happen to contain `:` or `/` can no longer alias the same key —
 * the channel and thread names live in separate, individually-compared
 * fields instead of a single `<ch>/<thread>` literal. Both the
 * `intents` membership set and the `seenTopics` first-message ledger key
 * on this type.
 */
const channelKeyOf = (channelName: ChannelName) => ({ kind: 'channel' as const, channelName })
const threadKeyOf = (channelName: ChannelName, threadName: ThreadName) => ({
  kind: 'thread' as const,
  channelName,
  threadName,
})
const newTopicsKeyOf = (channelName: ChannelName) => ({ kind: 'new-topics' as const, channelName })

type IntentKey =
  | ReturnType<typeof channelKeyOf>
  | ReturnType<typeof threadKeyOf>
  | ReturnType<typeof newTopicsKeyOf>

/**
 * A journaled runtime mutation, held while buffering so it can be replayed
 * onto the base {@link NarrowSet.load} installs on resume.
 */
type PendingDelta = { readonly op: 'add' | 'remove'; readonly key: IntentKey }

const intentKey = (intent: SubscribeIntent): IntentKey =>
  Match.value(intent).pipe(
    Match.discriminatorsExhaustive('kind')({
      channel: (i): IntentKey => channelKeyOf(i.channelName),
      thread: (i): IntentKey => threadKeyOf(i.channelName, i.threadName),
      'new-topics-in-channel': (i): IntentKey => newTopicsKeyOf(i.channelName),
    }),
  )

/**
 * Reverse of {@link intentKey}: reconstruct the `SubscribeIntent` a stored key
 * came from. The only non-identity mapping is `new-topics` → the intent's
 * `new-topics-in-channel` discriminator (the key normalises the longer name).
 */
const keyToIntent = (key: IntentKey): SubscribeIntent =>
  Match.value(key).pipe(
    Match.discriminatorsExhaustive('kind')({
      channel: (k): SubscribeIntent => ({ kind: 'channel', channelName: k.channelName }),
      thread: (k): SubscribeIntent => ({
        kind: 'thread',
        channelName: k.channelName,
        threadName: k.threadName,
      }),
      'new-topics': (k): SubscribeIntent => ({
        kind: 'new-topics-in-channel',
        channelName: k.channelName,
      }),
    }),
  )

/**
 * Leaving a channel leaves every topic in it too. The realm holds one row per
 * channel, so a topic left behind would keep that row, and the seat would go on
 * hearing a channel it had just been told it left.
 */
const withoutIntent = (keys: HashSet.HashSet<IntentKey>, key: IntentKey) =>
  key.kind === 'channel'
    ? HashSet.filter(keys, (held) => held.channelName !== key.channelName)
    : HashSet.remove(keys, key)

const channelKey = (ref: MessageRef): IntentKey => channelKeyOf(ref.channel.name)

const newTopicsKey = (ref: MessageRef): IntentKey => newTopicsKeyOf(ref.channel.name)

const threadKey = (ref: MessageRef): Option.Option<IntentKey> =>
  Option.map(ref.thread, (thread) => threadKeyOf(ref.channel.name, thread.name))

const refMatches = (ref: MessageRef, intents: HashSet.HashSet<IntentKey>): boolean =>
  HashSet.has(intents, channelKey(ref)) ||
  Option.exists(threadKey(ref), (tk) => HashSet.has(intents, tk))

export const createNarrowSet = (): NarrowSet => {
  let intents = HashSet.empty<IntentKey>()
  /** When the earliest message seen in each topic was sent. */
  let seenTopics = HashMap.empty<IntentKey, Timestamp>()
  const pending: PendingDelta[] = []
  let recording = false

  /**
   * First-message-per-topic match for a `new-topics:<ch>` intent. A
   * `new-topics` narrow delivers the first message of each
   * topic in a channel exactly once, consistent with the catch-up layer's
   * `firstMessagePerTopic` (channels-catch-up.ts) and the port contract
   * (ports.ts `NewTopicsInChannelSubscription`) — not channel-wide like a
   * whole-channel narrow.
   *
   * This is the one stateful match in the set: the decision *is* the record,
   * so it appends to `seenTopics`. A topic is identified by the same key a
   * thread intent uses, kept in a set separate from `intents`. Topic-less
   * messages never surface — "new topic" presupposes a topic. `seenTopics`
   * persists for the set's lifetime (an unsubscribe / resubscribe does not
   * re-surface an already-seen topic), matching the port's "exactly once per
   * adapter-instance lifetime" semantics.
   *
   * The pump calls `matches` once per event before its self-echo and dedup
   * guards (event-pump.ts), which is intentional: the bot's own first post in
   * a topic marks it seen (the bot created the topic; replies aren't "new"),
   * and new-topics only matches `message-posted`, so a given message id reaches
   * this path once.
   *
   * A missed message can arrive after a live reply to it, so one sent before
   * any seen in its topic is a first message too.
   */
  const newTopicsMatches = ({ ref, ts }: Message): boolean =>
    Option.match(threadKey(ref), {
      onNone: () => false,
      onSome: (tk) => {
        if (!HashSet.has(intents, newTopicsKey(ref))) return false
        if (Option.exists(HashMap.get(seenTopics, tk), (earliest) => earliest <= ts)) return false
        seenTopics = HashMap.set(seenTopics, tk, ts)
        return true
      },
    })

  const messagePostedMatches = (message: Message): boolean =>
    refMatches(message.ref, intents) || newTopicsMatches(message)

  return {
    add: (intent) => {
      const key = intentKey(intent)
      intents = HashSet.add(intents, key)
      if (recording) pending.push({ op: 'add', key })
    },
    remove: (intent) => {
      const key = intentKey(intent)
      intents = withoutIntent(intents, key)
      if (recording) pending.push({ op: 'remove', key })
    },
    has: (intent) => HashSet.has(intents, intentKey(intent)),
    size: () => HashSet.size(intents),
    intents: () => Arr.fromIterable(intents).map(keyToIntent),
    beginBuffering: () => {
      recording = true
    },
    load: (base) => {
      const seeded = Option.match(base, {
        onNone: () => intents,
        onSome: (next) => HashSet.fromIterable(next.map(intentKey)),
      })
      intents = pending.reduce(
        (acc, delta) =>
          delta.op === 'add' ? HashSet.add(acc, delta.key) : withoutIntent(acc, delta.key),
        seeded,
      )
      pending.length = 0
      recording = false
    },
    // `mentionsIdentity` consults no intent: a bot always receives its own
    // mentions. That is what makes an empty narrow set survivable — a seat
    // that has subscribed to nothing still hears its own name.
    matches: (event, botIdentityId): boolean =>
      Match.value(event).pipe(
        Match.discriminatorsExhaustive('kind')({
          'message-posted': (e) =>
            messagePostedMatches(e.message) || mentionsIdentity(e.message.mentions, botIdentityId),
          'mention-received': (e) =>
            refMatches(e.message.ref, intents) || mentionsIdentity(e.mentions, botIdentityId),
          'reaction-added': (e) => refMatches(e.target, intents),
          'reaction-removed': (e) => refMatches(e.target, intents),
        }),
      ),
  }
}
