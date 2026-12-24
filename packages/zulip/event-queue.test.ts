import { expect, test } from 'bun:test'
import { effectTest } from '@commy/testing/effect-test'
import { Duration, Effect, Exit, Schema } from 'effect'
import { TestClock } from 'effect/testing'
import { registerQueue, takeRenderings } from './event-queue.ts'
import { ZulipApiError, type ZulipHttp } from './http.ts'

const answer = <A>(schema: Schema.Decoder<A>, fields: Readonly<Record<string, unknown>> = {}) => {
  const response: unknown = { result: 'success', ...fields }
  return Schema.decodeUnknownEffect(schema)(response)
}

const holding = (events: ReadonlyArray<unknown>): Pick<ZulipHttp, 'get'> => ({
  get: (_path, schema) => answer(schema, { events }),
})

const rendered = (id: number, messageId: number): unknown => ({
  id,
  type: 'message',
  message: { id: messageId, content: `<p>${messageId}</p>` },
})

const POSITION = { queueId: 'renderings', lastEventId: 3 }

const take = (events: ReadonlyArray<unknown>, messageIds: ReadonlyArray<number>) =>
  Effect.runPromise(takeRenderings(holding(events), POSITION, new Set(messageIds)))

test('a rendering whose raw message has yet to arrive stays queued', async () => {
  const taken = await take([rendered(4, 100), rendered(5, 101), rendered(6, 102)], [100, 101])
  expect(taken.byMessageId.get(101)).toBe('<p>101</p>')
  expect(taken.next).toEqual({ queueId: 'renderings', lastEventId: 5 })
})

test('a batch with no messages leaves the queue where it was', async () => {
  const taken = await take([rendered(4, 100)], [])
  expect(taken.next).toEqual(POSITION)
})

test('heartbeats are passed over, up to the first message still to be asked about', async () => {
  const heartbeat = (id: number) => ({ id, type: 'heartbeat' })
  const quiet = await take([heartbeat(4), heartbeat(5)], [])
  expect(quiet.next.lastEventId).toBe(5)
  const busy = await take([rendered(4, 100), heartbeat(5), rendered(6, 101), heartbeat(7)], [100])
  expect(busy.next.lastEventId).toBe(5)
})

test('events that carry no rendering do not hide the ones that do', async () => {
  const taken = await take([{ id: 4, type: 'restart' }, { junk: true }, rendered(6, 100)], [100])
  expect(taken.byMessageId.get(100)).toBe('<p>100</p>')
  expect(taken.next.lastEventId).toBe(6)
})

test('a pair that cannot be completed leaves no rendering queue behind', async () => {
  const closed: unknown[] = []
  const refused = new ZulipApiError({
    message: 'try later',
    status: 429,
    code: undefined,
    retryAfter: 1,
  })
  const http: Pick<ZulipHttp, 'post' | 'delete'> = {
    post: (_path, schema, body) =>
      body?.['apply_markdown'] === true
        ? answer(schema, { queue_id: 'renderings', last_event_id: -1 })
        : Effect.fail(refused),
    delete: (_path, schema, params) => {
      closed.push(params)
      return answer(schema)
    },
  }
  expect(await Effect.runPromise(Effect.flip(registerQueue(http)))).toBe(refused)
  expect(closed).toEqual([{ queue_id: 'renderings' }])
})

effectTest(
  'a refused registration is reported even while closing the other queue hangs',
  () =>
    Effect.gen(function* () {
      const refused = new ZulipApiError({
        message: 'try later',
        status: 429,
        code: undefined,
        retryAfter: 1,
      })
      const registering = yield* Effect.forkChild(
        Effect.flip(
          registerQueue({
            post: (_path, schema, body) =>
              body?.['apply_markdown'] === true
                ? answer(schema, { queue_id: 'renderings', last_event_id: -1 })
                : Effect.fail(refused),
            delete: () => Effect.never,
          }),
        ),
      )
      yield* TestClock.adjust(Duration.seconds(10))
      expect(registering.pollUnsafe()).toEqual(Exit.succeed(refused))
    }),
  { layer: TestClock.layer() },
)
