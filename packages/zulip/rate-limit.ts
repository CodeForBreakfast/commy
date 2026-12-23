import { Clock, Data, Duration, Effect, Option, Random, Ref, Semaphore } from 'effect'
import type { ZulipApiError } from './http.ts'

/**
 * How long one call waits for the realm's rate limit before it reports it.
 *
 * It is Zulip's default rate-limit window, one minute per user. A caller still
 * held up after a whole window is up against demand the bucket cannot meet,
 * which waiting longer does not fix.
 */
export const RATE_LIMIT_RETRY_BUDGET = Duration.minutes(1)
const RATE_LIMIT_RETRY_BUDGET_MS = Duration.toMillis(RATE_LIMIT_RETRY_BUDGET)

const DEFAULT_RETRY_AFTER_MS = 1_000
const MIN_SPREAD_MS = 250
// A higher ceiling refuses less when very many clients share the account. But
// one much above this lets a client on a run of refusals miss its budget while
// the realm has room.
const MAX_SPREAD_MS = 20_000
const SPREAD_FACTOR = 4
const TURN_RECHECK_MS = 1_000

/** A call waited its whole budget. `lastRefusal` is the client's latest 429. */
export class RateLimitOutlasted extends Data.TaggedError('RateLimitOutlasted')<{
  readonly lastRefusal: ZulipApiError
  readonly waited: Duration.Duration
}> {}

type Pace = {
  readonly nextTurnAt: number
  /** The next turn falls at random within this long of the earliest it could. */
  readonly spreadMs: number
  /** Without another refusal by then, calls go straight out again. */
  readonly endsAt: number
  readonly lastRefusal: ZulipApiError
}

type PacerState = {
  /** Counts pace changes, so an answer to a call sent before one is ignored. */
  readonly generation: number
  /** None while the realm is not limiting this client. */
  readonly pace: Option.Option<Pace>
}

type Turn = Data.TaggedEnum<{
  Granted: { readonly generation: number }
  Wait: { readonly millis: number }
}>
const Turn = Data.taggedEnum<Turn>()

const isRateLimited = (err: ZulipApiError): boolean => err.status === 429

// Zulip checks the limit before it looks at the call, so its verdict on the call
// itself means the limit let it through. A transport failure or a 5xx may never
// have reached that check.
const passedRateLimit = (err: ZulipApiError): boolean =>
  err.status >= 200 && err.status < 500 && !isRateLimited(err)

// Capped, so that one absurd answer cannot silence the client for good.
const retryAfterMs = (err: ZulipApiError): number =>
  err.retryAfter === undefined
    ? DEFAULT_RETRY_AFTER_MS
    : Math.min(err.retryAfter * 1_000, RATE_LIMIT_RETRY_BUDGET_MS)

// The clock counts whole milliseconds, so a wait for a fraction of one could end
// before its turn.
const wholeMillis = Math.ceil

/**
 * Send one account's calls at the pace the realm admits them. Every call of a
 * `ZulipHttp` client goes through one of these.
 *
 * Until the realm refuses a call, calls go straight out. After that, until a
 * minute passes without a refusal, they start in turn with a gap between them,
 * so a client puts the same load on the realm however many calls it has
 * waiting. A turn does not wait for the answer to the one before it, because a
 * long poll would hold up everything behind it. A refusal costs the realm a
 * request and a log line even though it takes nothing from the bucket.
 *
 * Other processes may share the account, and the only sign of them is the
 * refusals. The realm's `retry-after` says when one more call fits and tells
 * every client much the same, so each adds a random spread to it. The spread
 * grows on a refusal and shrinks on an admission, so the clients between them
 * settle near the rate the realm admits. At the spread's ceiling each client
 * still asks a few times a minute, so past about a hundred clients refusals
 * grow with their number.
 */
export const makeRateLimitPacer = Effect.gen(function* () {
  const state = yield* Ref.make<PacerState>({ generation: 0, pace: Option.none() })
  const turns = yield* Semaphore.make(1)

  const requestTurn = Effect.gen(function* () {
    const now = yield* Clock.currentTimeMillis
    const jitter = yield* Random.next
    return yield* Ref.modify(state, (current): readonly [Turn, PacerState] => {
      const granted = Turn.Granted({ generation: current.generation })
      return Option.match(current.pace, {
        onNone: () => [granted, current],
        onSome: (pace) => {
          if (now >= pace.endsAt) return [granted, { ...current, pace: Option.none() }]
          if (now < pace.nextTurnAt) {
            return [Turn.Wait({ millis: pace.nextTurnAt - now }), current]
          }
          const nextTurnAt = wholeMillis(now + jitter * pace.spreadMs)
          return [granted, { ...current, pace: Option.some({ ...pace, nextTurnAt }) }]
        },
      })
    })
  })

  // An answer that lands during the wait can move the turn either way, so a long
  // wait asks again as it goes.
  const awaitTurn: Effect.Effect<number> = requestTurn.pipe(
    Effect.flatMap(
      Turn.$match({
        Granted: ({ generation }) => Effect.succeed(generation),
        Wait: ({ millis }) =>
          Effect.sleep(Math.min(millis, TURN_RECHECK_MS)).pipe(Effect.andThen(awaitTurn)),
      }),
    ),
  )

  const recordRefusal = (generation: number, refusal: ZulipApiError): Effect.Effect<void> =>
    Effect.gen(function* () {
      const now = yield* Clock.currentTimeMillis
      const jitter = yield* Random.next
      yield* Ref.update(state, (current) => {
        if (current.generation !== generation) return current
        const spreadMs = Option.match(current.pace, {
          onNone: () => MIN_SPREAD_MS,
          onSome: (pace) => Math.min(pace.spreadMs * SPREAD_FACTOR, MAX_SPREAD_MS),
        })
        const roomAt = now + retryAfterMs(refusal)
        return {
          generation: generation + 1,
          pace: Option.some({
            nextTurnAt: wholeMillis(roomAt + jitter * spreadMs),
            spreadMs,
            endsAt: roomAt + RATE_LIMIT_RETRY_BUDGET_MS,
            lastRefusal: refusal,
          }),
        }
      })
    })

  const recordAdmission = (generation: number): Effect.Effect<void> =>
    Effect.gen(function* () {
      const now = yield* Clock.currentTimeMillis
      const jitter = yield* Random.next
      yield* Ref.update(state, (current) =>
        current.generation !== generation || Option.isNone(current.pace)
          ? current
          : {
              generation: generation + 1,
              pace: Option.map(current.pace, (pace) => {
                const spreadMs = Math.max(pace.spreadMs / SPREAD_FACTOR, MIN_SPREAD_MS)
                return { ...pace, spreadMs, nextTurnAt: wholeMillis(now + jitter * spreadMs) }
              }),
            },
      )
    })

  const lastRefusal = Ref.get(state).pipe(
    Effect.map(({ pace }) => Option.map(pace, (p) => p.lastRefusal)),
  )

  return <A>(
    send: Effect.Effect<A, ZulipApiError>,
  ): Effect.Effect<A, ZulipApiError | RateLimitOutlasted> => {
    const attempt = (generation: number): Effect.Effect<A, ZulipApiError> =>
      send.pipe(
        Effect.tap(() => recordAdmission(generation)),
        Effect.tapError((err) => {
          if (isRateLimited(err)) return recordRefusal(generation, err)
          return passedRateLimit(err) ? recordAdmission(generation) : Effect.void
        }),
      )

    const sendInTurn = (startedAt: number): Effect.Effect<A, ZulipApiError | RateLimitOutlasted> =>
      Effect.gen(function* () {
        const elapsed = (yield* Clock.currentTimeMillis) - startedAt
        const turn = yield* turns
          .withPermit(awaitTurn)
          .pipe(Effect.timeoutOption(Math.max(RATE_LIMIT_RETRY_BUDGET_MS - elapsed, 0)))
        if (Option.isSome(turn)) {
          return yield* attempt(turn.value).pipe(
            Effect.catchIf(isRateLimited, () => sendInTurn(startedAt)),
          )
        }
        const now = yield* Clock.currentTimeMillis
        return yield* Option.match(yield* lastRefusal, {
          onNone: () => sendInTurn(now),
          onSome: (refusal) =>
            Effect.fail(
              new RateLimitOutlasted({
                lastRefusal: refusal,
                waited: Duration.millis(now - startedAt),
              }),
            ),
        })
      })

    return Effect.flatMap(Clock.currentTimeMillis, sendInTurn)
  }
})
