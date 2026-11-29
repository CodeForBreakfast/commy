/**
 * Support for the live suite's pool of reused channels.
 */

import { Option } from 'effect'

/**
 * Whether a member who is not a moderator may no longer move a message out of
 * its channel. `limitSeconds` is the realm's
 * `move_messages_between_streams_limit_seconds`, where none means no limit.
 * The realm allows a few seconds' grace past the limit, which this leaves out,
 * so a message it calls movable stays movable for a moment after.
 */
export const isPastMoveLimit = (
  limitSeconds: Option.Option<number>,
  nowSeconds: number,
  sentSeconds: number,
): boolean =>
  Option.match(limitSeconds, {
    onNone: () => false,
    onSome: (limit) => nowSeconds - sentSeconds > limit,
  })
