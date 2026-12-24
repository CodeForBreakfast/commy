import { Array as Arr, Effect, Order, pipe } from 'effect'

export type ReadableChannelsNarrow =
  | { readonly operator: 'channels'; readonly operand: 'public'; readonly negated?: true }
  | { readonly operator: 'is'; readonly operand: 'dm'; readonly negated: true }

/**
 * Zulip searches a channel the caller is not in only when the narrow names
 * that channel or `channels:public`. An `is:dm` term confines the search to
 * messages the caller received, even negated and beside a channel term. No
 * narrow can say "or", so the public channels and the private ones the caller
 * is in take a read each. The second leaves out direct messages, whose rows
 * carry no channel and fail the channel-message schemas.
 */
const PUBLIC_CHANNELS: ReadonlyArray<ReadableChannelsNarrow> = [
  { operator: 'channels', operand: 'public' },
]
const JOINED_PRIVATE_CHANNELS: ReadonlyArray<ReadableChannelsNarrow> = [
  { operator: 'channels', operand: 'public', negated: true },
  { operator: 'is', operand: 'dm', negated: true },
]

type Identified = { readonly id: number }

const byId = Order.mapInput(Order.Number, (row: Identified) => row.id)

/**
 * Read messages, oldest first, from every public channel, and those the caller
 * received in the private channels it is in. `read` runs once for each of the
 * two narrows, however many channels the realm has.
 */
export const acrossReadableChannels = <Row extends Identified, E, R>(
  read: (narrow: ReadonlyArray<ReadableChannelsNarrow>) => Effect.Effect<ReadonlyArray<Row>, E, R>,
): Effect.Effect<ReadonlyArray<Row>, E, R> =>
  Effect.forEach([PUBLIC_CHANNELS, JOINED_PRIVATE_CHANNELS], read, { concurrency: 2 }).pipe(
    Effect.map((reads) =>
      pipe(
        Arr.flatten(reads),
        Arr.sort(byId),
        // A channel made public or private between the two reads can be in both.
        Arr.dedupeAdjacentWith((a, b) => a.id === b.id),
      ),
    ),
  )
