/**
 * How `ZulipHttp` clients behave together against a realm that enforces its
 * per-user limit. The realm here counts what it admits and refuses, so these
 * tests assert on the load the clients put on it rather than on any one wait.
 */

import { expect } from 'bun:test'
import { effectTest } from '@commy/testing/effect-test'
import { Array as Arr, Clock, Duration, Effect, Fiber, Random, Ref, Result, Schema } from 'effect'
import { HttpClient, HttpClientResponse } from 'effect/http'
import { TestClock } from 'effect/testing'
import { ApiKey, BotEmail, makeZulipHttp, RealmUrl, ZulipApiError } from './http.ts'

const CALLS_PER_MINUTE = 200
const TOKEN_INTERVAL_MS = 60_000 / CALLS_PER_MINUTE
const ROUND_TRIP = Duration.millis(40)

// The most refusals per admission the realm may see while calls queue for it.
const MAX_REFUSED_PER_ADMITTED = 3

type Tally = { readonly admitted: number; readonly refused: number }

/**
 * A realm whose one user starts with an empty bucket that refills at
 * `CALLS_PER_MINUTE`. As in Zulip, a refusal says how long until one more call
 * fits, and takes nothing from the bucket.
 */
const makeCountingRealm = Effect.gen(function* () {
  const startedAt = yield* Clock.currentTimeMillis
  const tally = yield* Ref.make<Tally>({ admitted: 0, refused: 0 })
  const bucketFullAt = yield* Ref.make(startedAt + 60_000)

  const decide = Effect.gen(function* () {
    const now = yield* Clock.currentTimeMillis
    const retryAfterMs = yield* Ref.modify(bucketFullAt, (fullAt) => {
      const next = Math.max(fullAt, now) + TOKEN_INTERVAL_MS
      const over = next - (now + 60_000)
      return over > 0 ? [over, fullAt] : [0, next]
    })
    yield* Ref.update(tally, ({ admitted, refused }) =>
      retryAfterMs > 0 ? { admitted, refused: refused + 1 } : { admitted: admitted + 1, refused },
    )
    return retryAfterMs
  })

  const client = HttpClient.make((request) =>
    Effect.sleep(ROUND_TRIP).pipe(
      Effect.andThen(decide),
      Effect.map((retryAfterMs) =>
        HttpClientResponse.fromWeb(
          request,
          retryAfterMs > 0
            ? Response.json(
                {
                  result: 'error',
                  code: 'RATE_LIMIT_HIT',
                  msg: 'API usage exceeded rate limit',
                  'retry-after': retryAfterMs / 1_000,
                },
                { status: 429 },
              )
            : Response.json({ result: 'success' }),
        ),
      ),
    ),
  )
  return { client, tally: Ref.get(tally) }
})

const successSchema = Schema.Struct({ result: Schema.Literal('success') })

const makeSeat = (client: HttpClient.HttpClient) =>
  Effect.gen(function* () {
    const http = yield* makeZulipHttp({
      realmUrl: yield* RealmUrl('https://zulip.example.com'),
      email: yield* BotEmail('reader@example.com'),
      apiKey: yield* ApiKey('sekret'),
    })
    return { read: http.get('/messages', successSchema) }
  }).pipe(Effect.provideService(HttpClient.HttpClient, client))

const advance = (duration: Duration.Duration) =>
  Effect.forEach(
    Arr.range(1, Math.ceil(Duration.toMillis(duration) / 20)),
    () => TestClock.adjust('20 millis').pipe(Effect.andThen(Effect.yieldNow)),
    { discard: true },
  )

const expectRefusalsBounded = ({ admitted, refused }: Tally): void =>
  expect(refused).toBeLessThanOrEqual(MAX_REFUSED_PER_ADMITTED * admitted)

effectTest(
  'calls from several clients that together outlast a minute keep refusals to a small multiple of admissions',
  () =>
    Effect.gen(function* () {
      const realm = yield* makeCountingRealm
      const seats = yield* Effect.replicateEffect(makeSeat(realm.client), 6)
      const calls = seats.flatMap(({ read }) => Arr.replicate(Effect.result(read), 50))
      const fiber = yield* Effect.forkChild(Effect.all(calls, { concurrency: calls.length }))
      yield* advance(Duration.seconds(75))
      const results = yield* Fiber.join(fiber)

      const tally = yield* realm.tally
      expectRefusalsBounded(tally)

      const [successes, refusals] = Arr.partition(results, (result) => result)
      expect(successes.length).toBe(tally.admitted)
      for (const err of refusals) {
        expect(err).toBeInstanceOf(ZulipApiError)
        expect((err as ZulipApiError).status).toBe(429)
        expect((err as ZulipApiError).message).toContain('after commy waited 60s for it')
      }
      // The realm had room for 200 calls in the minute these waited.
      expect(successes.length).toBeGreaterThanOrEqual(0.85 * CALLS_PER_MINUTE)
    }).pipe(Random.withSeed('several-clients')),
  { layer: TestClock.layer(), timeout: 60_000 },
)

const SEEDS = Arr.makeBy(20, (n) => `room-for-all-${n}`)

for (const seed of SEEDS) {
  effectTest(
    `every waiting call completes when the realm has room for all of them within the minute (${seed})`,
    () =>
      Effect.gen(function* () {
        const realm = yield* makeCountingRealm
        const seats = yield* Effect.replicateEffect(makeSeat(realm.client), 6)
        const calls = seats.flatMap(({ read }) => Arr.replicate(Effect.result(read), 20))
        const fiber = yield* Effect.forkChild(Effect.all(calls, { concurrency: calls.length }))
        yield* advance(Duration.seconds(75))
        const results = yield* Fiber.join(fiber)

        expect(results.filter(Result.isFailure)).toEqual([])
        expectRefusalsBounded(yield* realm.tally)
      }).pipe(Random.withSeed(seed)),
    { layer: TestClock.layer(), timeout: 60_000 },
  )
}

effectTest(
  'many seats that never stop asking keep refusals to a small multiple of admissions',
  () =>
    Effect.gen(function* () {
      const realm = yield* makeCountingRealm
      const seats = yield* Effect.replicateEffect(makeSeat(realm.client), 70)
      const fiber = yield* Effect.forkChild(
        Effect.forEach(seats, ({ read }) => Effect.forever(Effect.result(read)), {
          concurrency: seats.length,
        }),
      )
      const minutes = 3
      yield* advance(Duration.minutes(minutes))
      yield* Fiber.interrupt(fiber)

      const tally = yield* realm.tally
      expectRefusalsBounded(tally)
      expect(tally.admitted).toBeGreaterThanOrEqual(0.85 * minutes * CALLS_PER_MINUTE)
    }).pipe(Random.withSeed('many-seats')),
  { layer: TestClock.layer(), timeout: 60_000 },
)

/** A realm that gives every call the answer it was last told to give. */
const makeScriptedRealm = Effect.gen(function* () {
  const status = yield* Ref.make(200)
  const answered = yield* Ref.make(0)
  const client = HttpClient.make((request) =>
    Effect.gen(function* () {
      yield* Effect.sleep(ROUND_TRIP)
      yield* Ref.update(answered, (n) => n + 1)
      const current = yield* Ref.get(status)
      const body =
        current === 200
          ? { result: 'success' }
          : { result: 'error', msg: 'refused', ...(current === 429 ? { 'retry-after': 1 } : {}) }
      return HttpClientResponse.fromWeb(request, Response.json(body, { status: current }))
    }),
  )
  return {
    client,
    answerWith: (next: number) => Ref.set(status, next),
    answered: Ref.get(answered),
  }
})

effectTest(
  'a call the realm answers with an error other than a rate limit speeds up the calls behind it',
  () =>
    Effect.gen(function* () {
      const realm = yield* makeScriptedRealm
      const { read } = yield* makeSeat(realm.client)
      yield* realm.answerWith(429)
      const refused = yield* Effect.forkChild(Effect.result(read))
      yield* advance(Duration.seconds(65))
      yield* Fiber.join(refused)

      yield* realm.answerWith(400)
      const before = yield* realm.answered
      const waiting = yield* Effect.forkChild(
        Effect.all(Arr.replicate(Effect.result(read), 20), { concurrency: 20 }),
      )
      yield* advance(Duration.seconds(65))
      const results = yield* Fiber.join(waiting)

      expect((yield* realm.answered) - before).toBe(20)
      for (const result of results) {
        expect(Result.isFailure(result) && (result.failure as ZulipApiError).status).toBe(400)
      }
    }).pipe(Random.withSeed('other-errors')),
  { layer: TestClock.layer(), timeout: 60_000 },
)

effectTest(
  'a client that is never quiet stops pacing its calls a minute after the last refusal',
  () =>
    Effect.gen(function* () {
      const realm = yield* makeScriptedRealm
      const { read } = yield* makeSeat(realm.client)
      yield* realm.answerWith(429)
      const steady = yield* Effect.forkChild(
        Effect.forever(Effect.result(read).pipe(Effect.andThen(Effect.sleep('5 seconds')))),
      )
      yield* advance(Duration.millis(500))
      yield* realm.answerWith(200)
      yield* advance(Duration.seconds(90))
      yield* Fiber.interrupt(steady)

      const before = yield* realm.answered
      const burst = yield* Effect.forkChild(
        Effect.all(Arr.replicate(read, 40), { concurrency: 40 }),
      )
      yield* advance(Duration.millis(100))
      expect((yield* realm.answered) - before).toBe(40)
      yield* Fiber.join(burst)
    }).pipe(Random.withSeed('never-quiet')),
  { layer: TestClock.layer(), timeout: 60_000 },
)

effectTest(
  'a retry-after longer than a minute does not stop the client asking again after one',
  () =>
    Effect.gen(function* () {
      const base = yield* makeScriptedRealm
      const oversized = HttpClient.make((request) =>
        Effect.succeed(
          HttpClientResponse.fromWeb(
            request,
            Response.json({ result: 'error', 'retry-after': 1_000_000 }, { status: 429 }),
          ),
        ),
      )
      const limiting = yield* Ref.make(true)
      const { read } = yield* makeSeat(
        HttpClient.make((request) =>
          Effect.flatMap(Ref.get(limiting), (on) =>
            (on ? oversized : base.client).execute(request),
          ),
        ),
      )
      const refused = yield* Effect.forkChild(Effect.result(read))
      yield* advance(Duration.seconds(61))
      expect(Result.isFailure(yield* Fiber.join(refused))).toBe(true)

      yield* Ref.set(limiting, false)
      const next = yield* Effect.forkChild(Effect.result(read))
      yield* advance(Duration.seconds(61))
      expect(Result.isSuccess(yield* Fiber.join(next))).toBe(true)
    }).pipe(Random.withSeed('oversized-retry-after')),
  { layer: TestClock.layer(), timeout: 60_000 },
)
