import { type Duration, Effect, Fiber } from 'effect'
import { TestClock } from 'effect/testing'

/**
 * Run `effect` to completion under `TestClock`, advancing the clock by `step`
 * until it settles or `maxAdvances` steps have passed. A sleep is only
 * registered once the work before it has run, so a single adjust can pass a
 * sleep that does not exist yet; advancing in a loop releases each sleep as
 * it appears.
 */
export const settleUnderTestClock = <A, E>(
  effect: Effect.Effect<A, E>,
  step: Duration.Input,
  maxAdvances: number,
): Effect.Effect<A, E> =>
  Effect.gen(function* () {
    const fiber = yield* Effect.forkChild(effect)
    for (let i = 0; i < maxAdvances; i++) {
      if (fiber.pollUnsafe() !== undefined) break
      yield* TestClock.adjust(step)
      yield* Effect.yieldNow
    }
    return yield* Fiber.join(fiber)
  })
