/**
 * A rendering queue beside a stubbed realm's own answers, for tests whose
 * subject is the raw queue. It answers the requests that open and drain that
 * second queue, so a test cans and counts only the raw queue's.
 *
 * Test-only — never imported by production code.
 */

import type { EventQueuePosition } from '@commy/core/ports'
import { webRequestOf } from '@commy/testing/stub-http-client'
import { Effect } from 'effect'
import { HttpClient, HttpClientResponse } from 'effect/http'

export const STUB_RENDERINGS: EventQueuePosition = { queueId: 'renderings', lastEventId: 0 }

export interface StubRendering {
  readonly messageId: number
  readonly content: string
}

export const withRenderingQueue = (
  client: HttpClient.HttpClient,
  renderings: ReadonlyArray<StubRendering> = [],
): HttpClient.HttpClient =>
  HttpClient.make((request, url) =>
    Effect.gen(function* () {
      const answer = (body: Readonly<Record<string, unknown>>) =>
        HttpClientResponse.fromWeb(request, Response.json({ result: 'success', ...body }))
      if (url.pathname === '/api/v1/register') {
        const body = yield* Effect.promise(() => webRequestOf(request, url).text())
        if (new URLSearchParams(body).get('apply_markdown') === 'true') {
          return answer({
            queue_id: STUB_RENDERINGS.queueId,
            last_event_id: STUB_RENDERINGS.lastEventId,
          })
        }
      }
      if (url.searchParams.get('queue_id') === STUB_RENDERINGS.queueId) {
        const drainedTo = Number(url.searchParams.get('last_event_id'))
        return answer({
          events: renderings
            .map(({ messageId, content }, index) => ({
              id: index + 1,
              type: 'message',
              message: { id: messageId, content },
            }))
            .filter((event) => event.id > drainedTo),
        })
      }
      return yield* client.execute(request)
    }),
  )
