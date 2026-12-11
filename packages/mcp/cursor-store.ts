import { join } from 'node:path'
import type { IdentityId, Timestamp } from '@commy/core/ports'
import { TimestampSchema } from '@commy/core/ports'
import { type Config, Context, Effect, FileSystem, Layer, Option, Schema } from 'effect'
import type { PlatformError } from 'effect/PlatformError'
import { commyStateDirConfig } from './state-home.ts'

/**
 * Persistent per-identity "have-seen-up-to" cursor.
 *
 * On resume the plugin reads the cursor for its identity to know how far
 * back to fetch missed @-mentions; on every observed mention the cursor
 * advances forward. The store is intentionally tiny: a single `lastSeenTs`
 * per identity, stored as JSON so a human can inspect or wipe it.
 *
 * `read` yields `Option.none` when no cursor file exists for the identity —
 * the "fresh acquire, nothing to replay" signal callers gate on. A file
 * that exists but cannot be parsed surfaces a `SchemaError` rather than
 * masquerading as absent, so a corrupt cursor is logged instead of
 * silently re-replaying from the beginning.
 *
 * Writes are monotonic — supplying a ts earlier than the stored value
 * is a no-op so out-of-order delivery on a single substrate does not
 * walk the cursor backwards. A corrupt prior file is treated as no
 * prior for the monotonic guard, so `write` recovers by overwriting it.
 */
export interface CursorStore {
  read(
    identityId: IdentityId,
  ): Effect.Effect<Option.Option<Timestamp>, PlatformError | Schema.SchemaError>
  write(identityId: IdentityId, ts: Timestamp): Effect.Effect<void, PlatformError>
}

/**
 * Context tag for the per-identity mentions cursor store.
 * The boot program reads it from context; the app layer registers
 * {@link FileCursorStoreLive} in production, tests register an in-memory
 * layer.
 */
export class CursorStoreTag extends Context.Service<CursorStoreTag, CursorStore>()('CursorStore') {}

export interface FileCursorStoreDeps {
  /** Directory the per-identity JSON files live under. Created lazily on first write. */
  readonly dir: string
  /**
   * The filesystem every read/write executes against, injected at
   * construction. {@link FileCursorStoreLive} reads it from
   * context (`NodeServices.layer`, provided once in the app layer).
   */
  readonly fs: FileSystem.FileSystem
}

const FILENAME_SAFE = /[^a-zA-Z0-9._-]/g

/**
 * Map an opaque identity id onto a single safe filename. The mapping
 * preserves alphanumerics / `-` / `_` / `.` verbatim and replaces
 * everything else with `_` — so path-traversal payloads (`../`, etc.)
 * collapse into a flat string with no separators, and the resulting
 * path is always a direct child of the configured directory.
 */
const cursorFilename = (id: IdentityId): string => {
  const safe = (id as string).replace(FILENAME_SAFE, '_')
  return `${safe}.json`
}

const CursorFileSchema = Schema.fromJsonString(Schema.Struct({ lastSeenTs: TimestampSchema }))
const decodeCursorFile = Schema.decodeUnknownEffect(CursorFileSchema)

const isNotFound = (error: PlatformError | Schema.SchemaError): boolean =>
  error._tag === 'PlatformError' && error.reason._tag === 'NotFound'

/**
 * Read and decode the cursor file at `path` against the supplied
 * `FileSystem`. A missing file becomes `Option.none`; a
 * present-but-unparseable file fails with the decode's `SchemaError`.
 * Other filesystem failures (permissions, etc.) propagate as
 * `PlatformError`.
 */
const readCursor = (
  fs: FileSystem.FileSystem,
  path: string,
): Effect.Effect<Option.Option<Timestamp>, PlatformError | Schema.SchemaError> =>
  fs.readFileString(path).pipe(
    Effect.flatMap(decodeCursorFile),
    Effect.map((file) => Option.some(file.lastSeenTs as Timestamp)),
    Effect.catchIf(isNotFound, () => Effect.succeed(Option.none<Timestamp>())),
  )

export const createFileCursorStore = (deps: FileCursorStoreDeps): CursorStore => {
  const { dir, fs } = deps
  const pathFor = (id: IdentityId): string => join(dir, cursorFilename(id))

  const read: CursorStore['read'] = (id) => readCursor(fs, pathFor(id))

  const write: CursorStore['write'] = (id, ts) =>
    readCursor(fs, pathFor(id)).pipe(
      Effect.catchTag('SchemaError', () => Effect.succeed(Option.none<Timestamp>())),
      Effect.flatMap((prior) =>
        Option.isSome(prior) && prior.value >= ts
          ? Effect.void
          : fs
              .makeDirectory(dir, { recursive: true })
              .pipe(
                Effect.andThen(fs.writeFileString(pathFor(id), JSON.stringify({ lastSeenTs: ts }))),
              ),
      ),
    )

  return { read, write }
}

/**
 * Cursor directory under the XDG state home. The plugin owns
 * `<state-home>/commy/cursors` and writes only there — the convention
 * asserted by `server.integration.test.ts`.
 */
export const cursorDirConfig: Config.Config<string> = commyStateDirConfig('cursors')

/**
 * Production cursor-store layer: a file-backed store
 * under the XDG state home. Reads `FileSystem` and the cursor directory
 * (via {@link cursorDirConfig} against the boot-edge ConfigProvider)
 * from context — the app layer provides `NodeServices.layer`
 * and the ConfigProvider once — and injects them into the
 * store at construction.
 *
 * `cursorDirConfig` always yields a value (an unset or empty
 * `XDG_STATE_HOME` falls back to the home directory), so a residual `ConfigError` here
 * means the config source itself is unavailable — an unrecoverable boot
 * fault, defected with `orDie` to keep the layer's error channel `never`.
 */
export const FileCursorStoreLive: Layer.Layer<CursorStoreTag, never, FileSystem.FileSystem> =
  Layer.effect(
    CursorStoreTag,
    Effect.all([FileSystem.FileSystem, Effect.orDie(cursorDirConfig)]).pipe(
      Effect.map(([fs, dir]) => createFileCursorStore({ dir, fs })),
    ),
  )
