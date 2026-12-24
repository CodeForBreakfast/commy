import { Array as Arr, Effect, Option, Schema } from 'effect'
import { isBadRequest, type ZulipApiError, type ZulipHttp, type ZulipParams } from './http.ts'
import { mentionTokens } from './mentions.ts'

/**
 * Zulip's rendering of a message, fetched deliberately and used only to
 * adjudicate mentions.
 *
 * `GET /messages` returns raw content or rendered content, never both —
 * `finalize_payload` deletes `rendered_content` when `apply_markdown` is
 * false. So a caller that needs the raw body (every caller: `body` must stay
 * raw markdown for edit round-tripping) and also needs Zulip's mention
 * decision has to read the message twice. That second read is what this
 * module bounds.
 */
export type RenderedContentLookup = (
  messageId: number,
) => Effect.Effect<Option.Option<string>, ZulipApiError | Schema.SchemaError>

const renderedMessagesSchema = Schema.Struct({
  result: Schema.Literal('success'),
  messages: Schema.Array(Schema.Struct({ id: Schema.Int, content: Schema.String })),
})

const renderedMessageSchema = Schema.Struct({
  result: Schema.Literal('success'),
  message: Schema.Struct({ content: Schema.String }),
})

/**
 * The candidate test. Raw content cannot false-negative the mention sigil — a
 * body Zulip renders a mention span for always contains the markup that
 * produced it — so a body with no token mentions nobody and is worth no
 * request. It can and does false-*positive* (a token in a code span, a name
 * belonging to no one), which is exactly what the rendered read then settles.
 */
export const mayMention = (content: string): boolean =>
  !Arr.isReadonlyArrayEmpty(mentionTokens(content))

const NEVER_RENDERED: RenderedContentLookup = () => Effect.succeedNone

/**
 * A lookup that reads one message's rendering on demand, one rate-limited
 * request each. The events path uses it only for a message whose rendering its
 * own queue has lost. It reads by id, because a search naming no channel finds
 * only messages the caller received.
 *
 * INVARIANT this call must not break: the pump's retry never gives up
 * (`defaultRetrySchedule`, wrapped around the whole poll step), so nothing
 * inside that step may fail *deterministically* — a failure that recurs on
 * every attempt stalls all inbound traffic, not only the message that caused
 * it. Substrate-level failures are fine; they resolve on their own. Zulip
 * refuses an id naming no message the caller may read, so that refusal is
 * read as not found. Anything that changes that — a stricter decode here, an
 * upstream change to the refusal — needs the pump's retry revisited, not just
 * this function.
 */
export const renderedContentPerMessage =
  (http: ZulipHttp): RenderedContentLookup =>
  (messageId) =>
    http.get(`/messages/${messageId}`, renderedMessageSchema, { apply_markdown: true }).pipe(
      Effect.map(({ message }) => Option.some(message.content)),
      Effect.catchIf(
        (e) => e._tag === 'ZulipApiError' && isBadRequest(e),
        () => Effect.succeedNone,
      ),
    )

/**
 * A lookup over a whole batch, built from **at most one** request: the same
 * query the caller already issued for raw content, re-issued with
 * `apply_markdown: true`, indexed by message id.
 *
 * This is the property the design rests on — a history read or a replay costs
 * one extra request whether it contains one mention or a hundred, so a
 * mention-dense thread cannot scale the request count. Keep it exactly one;
 * a refactor into a per-message fetch would silently reintroduce the cost
 * this bounds.
 *
 * A batch whose raw bodies carry no mention sigil at all costs nothing.
 */
export const renderedContentForBatch = (
  http: ZulipHttp,
  query: ZulipParams,
  messages: ReadonlyArray<{ readonly content: string }>,
): Effect.Effect<RenderedContentLookup, ZulipApiError | Schema.SchemaError> =>
  messages.some((m) => mayMention(m.content))
    ? http.get('/messages', renderedMessagesSchema, { ...query, apply_markdown: true }).pipe(
        Effect.map((res) => {
          const byId = new Map(res.messages.map((m) => [m.id, m.content]))
          return (messageId: number) => Effect.succeed(Option.fromNullishOr(byId.get(messageId)))
        }),
      )
    : Effect.succeed(NEVER_RENDERED)
