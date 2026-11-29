import { describe, expect, test } from 'bun:test'
import { Option } from 'effect'
import { isPastMoveLimit } from './live-pool.ts'

const WEEK_SECONDS = 604_800
const NOW_SECONDS = 1_000_000_000

describe('isPastMoveLimit', () => {
  test('a message sent within the limit can still be moved', () => {
    expect(
      isPastMoveLimit(Option.some(WEEK_SECONDS), NOW_SECONDS, NOW_SECONDS - WEEK_SECONDS),
    ).toBe(false)
  })

  test('a message sent longer ago than the limit cannot be moved', () => {
    expect(
      isPastMoveLimit(Option.some(WEEK_SECONDS), NOW_SECONDS, NOW_SECONDS - WEEK_SECONDS - 1),
    ).toBe(true)
  })

  test('a realm with no limit lets any message move', () => {
    expect(isPastMoveLimit(Option.none(), NOW_SECONDS, 0)).toBe(false)
  })
})
