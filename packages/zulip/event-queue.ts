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
import { Array as Arr, Effect, Filter, Option, Schema } from 'effect'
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
        http.delete('/events', closedSchema, { queue_id: renderings.queueId }).pipe(Effect.ignore),
      ),
    )
    return { ...raw, renderings }
  })

/** Wait for the queue's next events, or for Zulip's heartbeat. */
export const awaitEvents = (
  http: Pick<ZulipHttp, 'get'>,
  { queueId, lastEventId }: EventQueuePosition,
): Effect.Effect<ReadonlyArray<unknown>, ZulipApiError | Schema.SchemaError> =>
  http
    .get('/events', eventsResponseSchema, { queue_id: queueId, last_event_id: lastEventId })
    .pipe(Effect.map((res) => res.events))

const renderedMessageEventSchema = Schema.Struct({
  id: Schema.Int,
  type: Schema.Literal('message'),
  message: Schema.Struct({ id: Schema.Int, content: Schema.String }),
})
const decodeRenderedMessageEvent = Schema.decodeUnknownOption(renderedMessageEventSchema)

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
 * `next` moves only as far as the last message asked about. A rendering past
 * that belongs to a message the raw queue has still to deliver, and stays
 * queued for it even if the seat restarts in between.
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
        const lastAskedAbout = Arr.findLast(rendered, (e) => messageIds.has(e.message.id))
        return {
          byMessageId: new Map(rendered.map((e) => [e.message.id, e.message.content])),
          next: Option.match(lastAskedAbout, {
            onNone: () => position,
            onSome: (e) => ({ ...position, lastEventId: e.id }),
          }),
        }
      }),
    )
