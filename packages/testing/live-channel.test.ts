import { describe, expect, test } from 'bun:test'
import type { ChannelRef } from '@commy/core/ports'
import { Effect, Result } from 'effect'
import { LiveChannelMissing, requireLiveChannel } from './live-channel.ts'

const directoryListing = (...names: ReadonlyArray<string>) => ({
  listChannels: () =>
    Effect.succeed(names.map((name) => ({ id: name, name }) as unknown as ChannelRef)),
})

describe('requireLiveChannel', () => {
  test('passes when the realm lists the channel', async () => {
    const result = await Effect.runPromise(
      Effect.result(requireLiveChannel(directoryListing('test', 'sandbox'), 'test')),
    )
    expect(Result.isSuccess(result)).toBe(true)
  })

  test('fails naming the channel when the realm does not list it', async () => {
    const result = await Effect.runPromise(
      Effect.result(requireLiveChannel(directoryListing('test'), 'agent-comms-test')),
    )
    expect(Result.isFailure(result)).toBe(true)
    if (Result.isFailure(result)) {
      expect(result.failure).toBeInstanceOf(LiveChannelMissing)
      expect(result.failure.message).toContain('"agent-comms-test"')
    }
  })
})
