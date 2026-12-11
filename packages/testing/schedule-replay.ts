import { Duration, Effect, Option, Schedule } from 'effect'

/**
 * The delay a schedule picks before each recurrence when fed `inputs` in
 * order, replayed without sleeping. The replay starts its own clock at 0 and
 * advances it by each delay, so a schedule that budgets elapsed time sees the
 * time it asked to wait. It ends at the first input the schedule declines to
 * recur on.
 */
export const replayDelays = <Input>(
  schedule: Schedule.Schedule<unknown, Input>,
  inputs: ReadonlyArray<Input>,
): Effect.Effect<ReadonlyArray<Duration.Duration>> =>
  Effect.gen(function* () {
    const step = yield* Schedule.toStep(schedule)
    const delays: Array<Duration.Duration> = []
    let now = 0
    for (const input of inputs) {
      const decision = yield* Effect.option(step(now, input))
      if (Option.isNone(decision)) break
      const [, delay] = decision.value
      delays.push(delay)
      now += Duration.toMillis(delay)
    }
    return delays
  })
