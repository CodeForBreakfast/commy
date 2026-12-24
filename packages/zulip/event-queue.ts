/**
 * A seat's place in the realm's event stream: two Zulip event queues, one
 * carrying each message's raw markdown and one its rendering.
 *
 * A Zulip queue carries one form or the other, never both
 * (`MessageDict.finalize_payload` drops whichever `apply_markdown` did not ask
 * for), and a seat needs both: the raw body to show its agent, and the
 * rendering because it records who Zulip notified. Taking the rendering from a
 * queue means nobody has to read the message again to learn it.
 */

import type { EventQueueCursor, EventQueuePosition } from '@commy/core/ports'
import { Array as Arr, Duration, Effect, Filter, Option, Schema } from 'effect'
import type { ZulipApiError, ZulipHttp } from './http.ts'

const registerResponseSchema = Schema.Struct({
  result: Schema.Literal('success'),
  queue_id: Schema.String,
  last_event_id: Schema.Int,
})

// The envelope validates the events array loosely so a single shape-violating
// event cannot fail the whole batch. Each event is decoded on its own.
const eventsResponseSchema = Schema.Struct({
  result: Schema.Literal('success'),
  events: Schema.Array(Schema.Unknown),
})

interface QueueOptions {
  readonly eventTypes: ReadonlyArray<string>
  readonly rendered: boolean
  readonly idleTimeoutSecs: number | undefined
}

/**
 * How long the seat waits to close a queue it cannot use. Past this it leaves
 * the queue to idle out, rather than hold up its next try or its shutdown.
 */
const CLOSE_WITHIN = Duration.seconds(5)

const closedSchema = Schema.Struct({ result: Schema.Literal('success') })

const openQueue = (
  http: Pick<ZulipHttp, 'post'>,
  { eventTypes, rendered, idleTimeoutSecs }: QueueOptions,
): Effect.Effect<EventQueuePosition, ZulipApiError | Schema.SchemaError> =>
  http
    .post('/register', registerResponseSchema, {
      event_types: JSON.stringify(eventTypes),
      // Zulip otherwise answers with the current state of everything in
      // `event_types`, which for `realm_user` is the whole user list.
      fetch_event_types: JSON.stringify([]),
      apply_markdown: rendered,
      ...(idleTimeoutSecs === undefined ? {} : { idle_queue_timeout: idleTimeoutSecs }),
    })
    .pipe(Effect.map((res) => ({ queueId: res.queue_id, lastEventId: res.last_event_id })))

export const registerRenderingQueue = (
  http: Pick<ZulipHttp, 'post'>,
  idleTimeoutSecs?: number,
): Effect.Effect<EventQueuePosition, ZulipApiError | Schema.SchemaError> =>
  openQueue(http, { eventTypes: ['message'], rendered: true, idleTimeoutSecs })

/**
 * Register both queues, renderings first. A message that lands between the two
 * then reaches only the rendering queue, where nothing asks for it. The other
 * order would hand the seat a message with no rendering beside it. If the raw
 * queue is refused, the other is closed, or Zulip would go on filling it until
 * it idled out.
 *
 * The raw queue also carries `realm`, for the realm-wide settings that move a
 * consumer's capability surface, and `realm_user`, which keeps the seat's user
 * directory current.
 *
 * Neither queue carries a narrow. Zulip fixes a narrow at registration, and a
 * seat's subscriptions change afterwards.
 */
export const registerQueue = (
  http: Pick<ZulipHttp, 'post' | 'delete'>,
  idleTimeoutSecs?: number,
): Effect.Effect<EventQueueCursor, ZulipApiError | Schema.SchemaError> =>
  Effect.gen(function* () {
    const renderings = yield* registerRenderingQueue(http, idleTimeoutSecs)
    const raw = yield* openQueue(http, {
      eventTypes: ['message', 'reaction', 'realm', 'realm_user'],
      rendered: false,
      idleTimeoutSecs,
    }).pipe(
      Effect.onError(() =>
        http
          .delete('/events', closedSchema, { queue_id: renderings.queueId })
          .pipe(Effect.timeout(CLOSE_WITHIN), Effect.ignore),
      ),
    )
    return { ...raw, renderings }
  })

const pollUntilAnswered = (
  http: Pick<ZulipHttp, 'get'>,
  { queueId, lastEventId }: EventQueuePosition,
): Effect.Effect<ReadonlyArray<unknown>, ZulipApiError | Schema.SchemaError> =>
  http
    .get('/events', eventsResponseSchema, { queue_id: queueId, last_event_id: lastEventId })
    .pipe(Effect.map((res) => res.events))

/**
 * Wait for the raw queue's next events, or for Zulip's heartbeat.
 *
 * A second poll waits on the rendering queue meanwhile, only to keep it alive.
 * Zulip counts a queue as idle from the last poll that waited on it
 * (`connect_handler`), so the reads `takeRenderings` makes do not count. Its
 * answer is dropped, which loses nothing, because Zulip holds an event until a
 * later poll names a position past it. Its failure is dropped too, because
 * `takeRenderings` meets the same one.
 */
export const awaitEvents = (
  http: Pick<ZulipHttp, 'get'>,
  queue: EventQueueCursor,
): Effect.Effect<ReadonlyArray<unknown>, ZulipApiError | Schema.SchemaError> =>
  Effect.raceFirst(
    pollUntilAnswered(http, queue),
    pollUntilAnswered(http, queue.renderings).pipe(Effect.ignore, Effect.andThen(Effect.never)),
  )

const renderedMessageEventSchema = Schema.Struct({
  id: Schema.Int,
  type: Schema.Literal('message'),
  message: Schema.Struct({ id: Schema.Int, content: Schema.String }),
})
const decodeRenderedMessageEvent = Schema.decodeUnknownOption(renderedMessageEventSchema)

const queuedEventSchema = Schema.Struct({ id: Schema.Int, type: Schema.String })
const decodeQueuedEvent = Schema.decodeUnknownOption(queuedEventSchema)

export interface QueuedRenderings {
  /** Rendered content by message id. */
  readonly byMessageId: ReadonlyMap<number, string>
  /** Where to read from next, once the messages asked about are dealt with. */
  readonly next: EventQueuePosition
}

/**
 * The renderings waiting beside a batch of raw messages.
 *
 * Never waits. Zulip puts a message on all of a user's queues in one step
 * (`process_message_event`), so once the raw queue has handed a message over,
 * its rendering is either already here or not coming.
 *
 * `next` moves past the last message asked about and stops at the message after
 * it. That one's raw form has still to arrive, so its rendering stays queued
 * even if the seat restarts in between. Heartbeats are passed over, because a
 * poll that finds one queued returns at once instead of waiting.
 */
export const takeRenderings = (
  http: Pick<ZulipHttp, 'get'>,
  position: EventQueuePosition,
  messageIds: ReadonlySet<number>,
): Effect.Effect<QueuedRenderings, ZulipApiError | Schema.SchemaError> =>
  http
    .get('/events', eventsResponseSchema, {
      queue_id: position.queueId,
      last_event_id: position.lastEventId,
      dont_block: true,
    })
    .pipe(
      Effect.map((res) => {
        const rendered = Arr.filterMap(
          res.events,
          Filter.fromPredicateOption(decodeRenderedMessageEvent),
        )
        const askedThrough = Arr.findLast(rendered, (e) => messageIds.has(e.message.id)).pipe(
          Option.match({ onNone: () => position.lastEventId, onSome: (e) => e.id }),
        )
        const doneWith = Arr.takeWhile(
          Arr.filterMap(res.events, Filter.fromPredicateOption(decodeQueuedEvent)),
          (e) => e.id <= askedThrough || e.type !== 'message',
        )
        return {
          byMessageId: new Map(rendered.map((e) => [e.message.id, e.message.content])),
          next: Option.match(Arr.last(doneWith), {
            onNone: () => position,
            onSome: (e) => ({ ...position, lastEventId: e.id }),
          }),
        }
      }),
    )
