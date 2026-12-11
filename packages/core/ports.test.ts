import { expect, test } from 'bun:test'
import { Effect, Result } from 'effect'

import type { ChannelName, MessagePublisher } from './ports.ts'
import {
  decodeBotName,
  decodeChannelId,
  decodeChannelName,
  decodeDisplayName,
  decodeEmoji,
  decodeIdentityId,
  decodeMessageBody,
  decodeMessageBodySync,
  decodeMessageId,
  decodeThreadName,
  decodeTimestamp,
  UnknownIdentity,
} from './ports.ts'

test('UnknownIdentity names both the bot name and the substrate in its message', () => {
  const err = new UnknownIdentity({ botName: 'polecat-7', substrate: 'discord' })
  expect(err).toBeInstanceOf(Error)
  expect(err.message).toContain('polecat-7')
  expect(err.message).toContain('discord')
  expect(err._tag).toBe('UnknownIdentity')
})

test('UnknownIdentity keeps its error type as its name', () => {
  const err = new UnknownIdentity({ botName: 'polecat-7', substrate: 'discord' })
  expect(err.name).not.toBe('polecat-7')
  expect(String(err)).not.toStartWith('polecat-7')
})

const runResult = <A, E>(effect: Effect.Effect<A, E>): Result.Result<A, E> =>
  Effect.runSync(Effect.result(effect))

const expectDecodes = <A, E>(effect: Effect.Effect<A, E>, expected: unknown): void => {
  const result = runResult(effect)
  expect(Result.isSuccess(result)).toBe(true)
  if (Result.isSuccess(result)) {
    expect(result.success).toBe(expected as A)
  }
}

const expectSchemaError = <A, E>(effect: Effect.Effect<A, E>): void => {
  const result = runResult(effect)
  expect(Result.isFailure(result)).toBe(true)
  if (Result.isFailure(result)) {
    expect((result.failure as { readonly _tag: string })._tag).toBe('SchemaError')
  }
}

test('decodeIdentityId succeeds on a non-empty input', () => {
  expectDecodes(decodeIdentityId('value'), 'value')
})

test('decodeIdentityId fails with a SchemaError on the empty string', () => {
  expectSchemaError(decodeIdentityId(''))
})

test('decodeChannelId succeeds on a non-empty input', () => {
  expectDecodes(decodeChannelId('value'), 'value')
})

test('decodeChannelId fails with a SchemaError on the empty string', () => {
  expectSchemaError(decodeChannelId(''))
})

test('decodeChannelName succeeds on a non-empty input', () => {
  expectDecodes(decodeChannelName('value'), 'value')
})

test('decodeChannelName fails with a SchemaError on the empty string', () => {
  expectSchemaError(decodeChannelName(''))
})

test('decodeMessageId succeeds on a non-empty input', () => {
  expectDecodes(decodeMessageId('value'), 'value')
})

test('decodeMessageId fails with a SchemaError on the empty string', () => {
  expectSchemaError(decodeMessageId(''))
})

test('decodeThreadName succeeds on a non-empty input', () => {
  expectDecodes(decodeThreadName('value'), 'value')
})

test('decodeThreadName fails with a SchemaError on the empty string', () => {
  expectSchemaError(decodeThreadName(''))
})

test('decodeMessageBody succeeds on a non-empty input', () => {
  expectDecodes(decodeMessageBody('value'), 'value')
})

test('decodeMessageBody fails with a SchemaError on the empty string', () => {
  expectSchemaError(decodeMessageBody(''))
})

test('decodeDisplayName succeeds on a non-empty input', () => {
  expectDecodes(decodeDisplayName('value'), 'value')
})

test('decodeDisplayName fails with a SchemaError on the empty string', () => {
  expectSchemaError(decodeDisplayName(''))
})

test('decodeBotName succeeds on a non-empty input', () => {
  expectDecodes(decodeBotName('value'), 'value')
})

test('decodeBotName fails with a SchemaError on the empty string', () => {
  expectSchemaError(decodeBotName(''))
})

test('decodeTimestamp succeeds on 0', () => {
  expectDecodes(decodeTimestamp(0), 0)
})

test('decodeTimestamp fails with a SchemaError on a negative number', () => {
  expectSchemaError(decodeTimestamp(-1))
})

test('decodeEmoji accepts a single-character shortcode', () => {
  expectDecodes(decodeEmoji('a'), 'a')
})

test('decodeEmoji accepts a shortcode containing a control char / newline', () => {
  expectDecodes(decodeEmoji('sm\nile'), 'sm\nile')
})

test('decodeEmoji fails with a SchemaError on values wrapped in surrounding colons', () => {
  expectSchemaError(decodeEmoji(':smile:'))
})

test('decodeEmoji fails with a SchemaError on a leading colon', () => {
  expectSchemaError(decodeEmoji(':smile'))
})

test('decodeEmoji fails with a SchemaError on a trailing colon', () => {
  expectSchemaError(decodeEmoji('smile:'))
})

test('decodeEmoji fails with a SchemaError on the empty string', () => {
  expectSchemaError(decodeEmoji(''))
})

test('MessagePublisher.post rejects an unbranded body at the type level', () => {
  // A bare `string` for the MessageBody-branded `body` param must not compile.
  // Method-vs-arrow syntax is irrelevant: strictFunctionTypes bivariance only
  // loosens function-type *assignability*, never a direct call-site argument
  // check — so the brand bites even though `post` is declared with method
  // shorthand. If it stops firing, the MessageBody brand has genuinely been
  // weakened.
  const proof = (publisher: MessagePublisher, channel: ChannelName): void => {
    // @ts-expect-error — body must be MessageBody, not string
    void publisher.post(channel, 'raw-unbranded-body')
    void publisher.post(channel, decodeMessageBodySync('branded-ok'))
  }
  expect(proof).toBeTypeOf('function')
})
