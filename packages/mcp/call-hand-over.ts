import { join } from 'node:path'
import {
  Clock,
  type Config,
  Context,
  Duration,
  Effect,
  FileSystem,
  Layer,
  Option,
  Schema,
} from 'effect'
import type { PlatformError } from 'effect/PlatformError'
import { commyStateDirConfig } from './state-home.ts'

/**
 * The session a tool call comes from, as the Claude Code plugin's hook leaves
 * it. The fields carry the names of the tool-call arguments through which any
 * other host supplies the same two values.
 */
const CallingSession = Schema.Struct({
  session_id: Schema.String,
  cwd: Schema.optionalKey(Schema.String),
})

export type CallingSession = typeof CallingSession.Type

const decodeCallingSession = Schema.decodeUnknownEffect(Schema.fromJsonString(CallingSession))

/**
 * Claude Code names each call in the request's `_meta`, by the same id its
 * hooks receive as `tool_use_id`. Claude Code does not document the key. The
 * id becomes a file name, so one that could be a path is no id.
 */
const decodeCallMeta = Schema.decodeUnknownOption(
  Schema.Struct({
    'claudecode/toolUseId': Schema.String.check(Schema.isPattern(/^[\w-]+$/)),
  }),
)

/** Longer than a call plausibly waits for the user to permit it. */
const ABANDONED_AFTER = Duration.days(7)

export interface CallHandOver {
  /**
   * Take what was left for the call whose request metadata this is. Each call
   * has a file of its own, so concurrent sessions and subagents cannot take
   * each other's.
   */
  take(
    meta: unknown,
  ): Effect.Effect<Option.Option<CallingSession>, PlatformError | Schema.SchemaError>
  /** Remove what was left for calls that were refused and so never arrived. */
  readonly sweep: Effect.Effect<void, PlatformError>
}

export class CallHandOverTag extends Context.Service<CallHandOverTag, CallHandOver>()(
  'CallHandOver',
) {}

export const createCallHandOver = (deps: {
  readonly dir: string
  readonly fs: FileSystem.FileSystem
}): CallHandOver => {
  const { dir, fs } = deps

  const readIfLeft = (path: string): Effect.Effect<Option.Option<string>, PlatformError> =>
    fs.readFileString(path).pipe(
      Effect.asSome,
      Effect.catchReason('PlatformError', 'NotFound', () => Effect.succeedNone),
    )

  // A file that will not go is the sweep's to remove, not a reason to refuse
  // the call.
  const takeFile = (path: string) =>
    readIfLeft(path).pipe(
      Effect.tap(() => Effect.ignore(fs.remove(path))),
      Effect.flatMap(
        Option.match({
          onNone: () => Effect.succeedNone,
          onSome: (contents) => Effect.asSome(decodeCallingSession(contents)),
        }),
      ),
    )

  const removeIfAbandoned = (path: string, now: number): Effect.Effect<void, PlatformError> =>
    fs.stat(path).pipe(
      Effect.flatMap(({ mtime }) =>
        Option.exists(
          mtime,
          (written) => now - written.getTime() > Duration.toMillis(ABANDONED_AFTER),
        )
          ? fs.remove(path)
          : Effect.void,
      ),
      Effect.catchReason('PlatformError', 'NotFound', () => Effect.void),
    )

  return {
    take: (meta) =>
      Option.match(decodeCallMeta(meta), {
        onNone: () => Effect.succeedNone,
        onSome: (call) => takeFile(join(dir, call['claudecode/toolUseId'])),
      }),
    sweep: Effect.all([Clock.currentTimeMillis, fs.readDirectory(dir)]).pipe(
      Effect.flatMap(([now, names]) =>
        Effect.forEach(names, (name) => removeIfAbandoned(join(dir, name), now), {
          concurrency: 8,
          discard: true,
        }),
      ),
      Effect.catchReason('PlatformError', 'NotFound', () => Effect.void),
    ),
  }
}

/** The plugin's hook resolves the same directory in `hooks/hand-over-call.ts`. */
export const callHandOverDirConfig: Config.Config<string> = commyStateDirConfig('calls')

export const FileCallHandOverLive: Layer.Layer<CallHandOverTag, never, FileSystem.FileSystem> =
  Layer.effect(
    CallHandOverTag,
    Effect.all([FileSystem.FileSystem, Effect.orDie(callHandOverDirConfig)]).pipe(
      Effect.map(([fs, dir]) => createCallHandOver({ dir, fs })),
    ),
  )
