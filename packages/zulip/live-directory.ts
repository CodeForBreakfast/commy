/**
 * The realm's users as a running seat knows them: read once, then kept current
 * by the `realm_user` events on the seat's own queue. Zulip sends those ahead
 * of anything the user goes on to do, so a user who joins is known before
 * their first message arrives.
 */

import type { Identity } from '@commy/core/ports'
import { decodeDisplayName, decodeIdentityId } from '@commy/core/ports'
import { Effect, Match, Option, Schema } from 'effect'

export type UsersById = ReadonlyMap<number, Identity>

const userChangeSchema = Schema.Union([
  Schema.Struct({
    op: Schema.Literal('add'),
    person: Schema.Struct({
      user_id: Schema.Int,
      full_name: Schema.String,
      is_bot: Schema.Boolean,
    }),
  }),
  Schema.Struct({
    op: Schema.Literal('update'),
    person: Schema.Struct({ user_id: Schema.Int, full_name: Schema.String }),
  }),
])
const decodeUserChange = Schema.decodeUnknownOption(userChangeSchema)

export const memberIdentity = (member: {
  readonly user_id: number
  readonly full_name: string
  readonly is_bot: boolean
}): Effect.Effect<Identity, Schema.SchemaError> =>
  Effect.all({
    id: decodeIdentityId(String(member.user_id)),
    name: decodeDisplayName(member.full_name),
  }).pipe(
    Effect.map(({ id, name }): Identity => ({ id, name, kind: member.is_bot ? 'agent' : 'human' })),
  )

/**
 * The users after a `realm_user` event. Most changes to a user, such as a new
 * avatar or role, say nothing about who they are and leave the map as it was.
 * A rename does not say whether the user is a person or an agent.
 */
export const afterUserChange = (
  users: UsersById,
  event: unknown,
): Effect.Effect<UsersById, Schema.SchemaError> =>
  Option.match(decodeUserChange(event), {
    onNone: () => Effect.succeed(users),
    onSome: (change) =>
      Match.value(change).pipe(
        Match.discriminatorsExhaustive('op')({
          add: ({ person }) =>
            memberIdentity(person).pipe(
              Effect.map((identity) => new Map([...users, [person.user_id, identity]])),
            ),
          update: ({ person }) =>
            Effect.all({
              id: decodeIdentityId(String(person.user_id)),
              name: decodeDisplayName(person.full_name),
            }).pipe(
              Effect.map(({ id, name }) => {
                const kind = users.get(person.user_id)?.kind ?? 'unknown'
                return new Map([...users, [person.user_id, { id, name, kind }]])
              }),
            ),
        }),
      ),
  })
