import { expect, test } from 'bun:test'
import { Duration, Effect, Schedule } from 'effect'
import { replayDelays } from './schedule-replay.ts'

const millis = (delays: ReadonlyArray<Duration.Duration>) => delays.map(Duration.toMillis)

test('replayDelays reports the delay before each recurrence', async () => {
  const delays = await Effect.runPromise(
    replayDelays(Schedule.exponential(Duration.seconds(1)), [1, 2, 3]),
  )
  expect(millis(delays)).toEqual([1000, 2000, 4000])
})

test('replayDelays stops at the first input the schedule declines', async () => {
  const delays = await Effect.runPromise(replayDelays(Schedule.recurs(2), [1, 2, 3, 4]))
  expect(millis(delays)).toEqual([0, 0])
})
