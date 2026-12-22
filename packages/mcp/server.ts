import { basename, isAbsolute, join, relative, sep } from 'node:path'
import { stderrLoggerLayer } from '@commy/core/logging'
import type {
  AcquiredIdentity,
  AgentComms,
  BindError,
  InboxError,
  MessageInbox,
} from '@commy/core/ports'
import {
  AttachmentError,
  decodeChannelName,
  decodeThreadName,
  IdentityError,
  isBindError,
} from '@commy/core/ports'
import { NodeRuntime, NodeServices } from '@effect/platform-node'
import { StdioServerTransport } from '@modelcontextprotocol/sdk/server/stdio.js'
import type { Transport } from '@modelcontextprotocol/sdk/shared/transport.js'
import {
  Cause,
  ConfigProvider,
  Data,
  Deferred,
  Duration,
  Effect,
  Fiber,
  FileSystem,
  Layer,
  Option,
  Predicate,
  Ref,
  Schedule,
} from 'effect'
import { FetchHttpClient, type HttpClient } from 'effect/http'
import { ChildProcessSpawner } from 'effect/process'
import type { BotName, GitContext, ParsedEnv, ProjectSlug, SessionId } from './bootstrap.ts'
import {
  readGitContext as defaultReadGitContext,
  deriveProject,
  type EnvConfigError,
  envConfigError,
  envConfigProvider,
  parseEnv,
  readBootSessionId,
  SubstrateAdapter,
  subscribeFromEnv,
  ZulipAdapterLive,
} from './bootstrap.ts'
import { CallHandOverTag, FileCallHandOverLive } from './call-hand-over.ts'
import { catchUpChannels } from './channels-catch-up.ts'
import { CursorStoreTag, FileCursorStoreLive } from './cursor-store.ts'
import { createEnsureBound } from './ensure-bound.ts'
import type { Notifier } from './event-pump.ts'
import { channelNotifier, startEventPump } from './event-pump.ts'
import type { EnsureBoundError, IdentityCache } from './identity-cache.ts'
import { createEphemeralIdentityCache, createSingleIdentityCache } from './identity-cache.ts'
import { buildMcpServer } from './mcp-server.ts'
import { type CatchUpError, catchUpMentions } from './mentions-catch-up.ts'
import type { NarrowSet } from './narrow-set.ts'
import { createNarrowSet } from './narrow-set.ts'
import { FileQueueStateStoreLive, QueueStateStoreTag } from './queue-state-store.ts'
import { raceReleaseAgainstTimeout } from './release-shutdown.ts'
import { ResumeOutcomeLive, ResumeOutcome as ResumeOutcomeTag } from './resume-outcome.ts'
import {
  binderFor,
  installBinder,
  SessionBinderLive,
  SessionBinder as SessionBinderTag,
} from './session-binder.ts'
import { withSessionContext } from './session-context.ts'
import { SessionIdLive, SessionId as SessionIdTag } from './session-id.ts'
import type { SubscribeIntent, SubscribeTokenError } from './subscribe-parser.ts'
import { intentToTarget, intentToToken } from './subscribe-parser.ts'
import type { PersistedTopicIntents } from './subscription-restore.ts'
import {
  persistSubscriptions,
  restoreSubscriptions,
  seedDefaultsIfFresh,
} from './subscription-restore.ts'
import { FileSubscriptionStoreLive, SubscriptionStoreTag } from './subscription-store.ts'
import { registerTools } from './tools.ts'

/**
 * Boot failed in a way the operator must fix — the persistent-mode eager
 * acquire was rejected by the substrate. `makeProgram` emits the stderr
 * diagnostic and then fails with this; `runMain`'s default teardown maps
 * the failure Exit to process exit code 1.
 */
export class BootError extends Data.TaggedError('BootError')<{
  readonly message: string
}> {}

/**
 * Non-service deps for {@link makeProgram}. Services (the substrate
 * adapter, cursor store, ConfigProvider, logger) arrive through the app
 * Layer; these are the remaining per-run knobs production defaults and
 * tests override.
 */
export interface ProgramParams {
  /**
   * MCP transport to connect before spawning the event pump. Production
   * passes `new StdioServerTransport()`; the integration harness passes
   * an `InMemoryTransport`. Omitted (unit tests) → the MCP server is
   * built but never connected, safe only when no inbound events flow.
   */
  readonly transport?: Transport
  /**
   * Override the notifier the event pump dispatches into. Defaults to
   * `channelNotifier(mcp)`. Tests substitute a spy to assert on the
   * wire shape without driving a transport.
   */
  readonly notifier?: Notifier
  /**
   * Git-context probe for per-call project derivation.
   * Defaults to the real `git -C <cwd>` shell-out. Tests inject a fake
   * so derivation doesn't depend on the runner's cwd or git state.
   */
  readonly readGitContext?: (cwd: string) => Effect.Effect<GitContext>
  /**
   * The directory the host launched this child in. Claude Code launches it in
   * the session's own directory, so it names the project for an identity bound
   * at boot, and for a call whose own cwd names no project.
   */
  readonly launchCwd?: string
  /**
   * Logger Layer for diagnostics. Provided both at the program edge (so
   * the boot fiber + forked pump route `Effect.log*` to STDERR off the
   * MCP STDOUT channel) and onto the ephemeral `onAcquire` callback,
   * which runs on the cache's own runtime edge and so can't inherit the
   * program fiber's logger FiberRef. Defaults to {@link stderrLoggerLayer};
   * tests pass `captureLogger(lines)`.
   */
  readonly loggerLayer?: Layer.Layer<never>
  /**
   * Completion trigger raced against the daemon event pump.
   * Production passes {@link clientDisconnect} over
   * `process.stdin` so the server exits when its MCP client closes the
   * stdio pipe — the only disconnect signal a plain parent exit delivers
   * (no SIGINT/SIGTERM). Omitted (tests, and the one-shot integration
   * harness) → shutdown is driven solely by the event stream ending or a
   * fiber interrupt.
   */
  readonly shutdownSignal?: Effect.Effect<void>
}

/** Race budget for `identity.release()` in the shutdown finalizer. */
const RELEASE_TIMEOUT_MS = 5000

/**
 * Type-2 default sub set for interactive CC sessions. Fires
 * once per ephemeral slot, right after the substrate-side acquire
 * resolves: registers the project broadcast topic
 * `<project>/general` (skipped when no project slug could be
 * derived). Mentions need no narrow — they arrive unconditionally.
 *
 * Failures are swallowed with a log line — the bot is already minted at
 * this point and refusing the caller's tool call over a transient
 * substrate hiccup would be worse than the missing default. The
 * operator can compose the narrows by hand via the `subscribe` MCP
 * tool. Per-narrow registration is idempotent on both sides (Set-backed
 * narrowSet, Zulip's per-stream subscribe).
 */
const createType2DefaultsOnAcquire = (
  narrowSet: NarrowSet,
  inbox: MessageInbox,
): ((project: ProjectSlug | undefined) => Effect.Effect<void>) => {
  const registerIntent = (intent: SubscribeIntent): Effect.Effect<void, BindError | InboxError> =>
    Effect.sync(() => narrowSet.add(intent)).pipe(
      Effect.andThen(inbox.subscribe(intentToTarget(intent))),
    )
  return (project) =>
    (project !== undefined
      ? Effect.all([decodeChannelName(project), decodeThreadName('general')]).pipe(
          Effect.flatMap(([channelName, threadName]) =>
            registerIntent({ kind: 'thread', channelName, threadName }),
          ),
        )
      : Effect.void
    ).pipe(
      Effect.catch((err) =>
        Effect.logError(
          `commy plugin: Type-2 default narrow registration failed: ${Cause.pretty(Cause.fail(err))}`,
        ),
      ),
    )
}

/**
 * Type-1 default sub set for persistent project concierges.
 * Fires once at boot, immediately after the persistent-mode eager
 * acquire resolves. Registers:
 *
 *   1. `new-topics:<project>` — first message of every new topic in the
 *      project channel. Concierge-specific delivery rule so a fresh
 *      enquiry surfaces while replies in unrelated topics stay quiet.
 *   2. `<project>/general` — project broadcast topic.
 *
 * Both are skipped when no project slug resolves from `COMMY_PROJECT`,
 * leaving the set empty — mentions still arrive, because they are
 * unconditional and need no narrow. Failures swallow with a log
 * line — the bot is already minted at this point and refusing service
 * over a transient substrate hiccup would be worse than the missing
 * default. The operator can compose narrows by hand via the `subscribe`
 * MCP tool.
 *
 * Returns the intents that were submitted to the substrate so the
 * boot-time channels catch-up can include them in its
 * recent-traffic skim.
 */
const logType1Failure = (err: unknown): Effect.Effect<void> =>
  Effect.logError(
    `commy plugin: Type-1 default narrow registration failed: ${Cause.pretty(Cause.fail(err))}`,
  )

const registerType1DefaultsOnBoot = (
  inbox: MessageInbox,
  narrowSet: NarrowSet,
  project: ProjectSlug | undefined,
): Effect.Effect<ReadonlyArray<SubscribeIntent>> =>
  (project !== undefined
    ? Effect.all([decodeChannelName(project), decodeThreadName('general')]).pipe(
        Effect.map(
          ([channelName, threadName]): ReadonlyArray<SubscribeIntent> => [
            { kind: 'new-topics-in-channel', channelName },
            { kind: 'thread', channelName, threadName },
          ],
        ),
      )
    : Effect.succeed<ReadonlyArray<SubscribeIntent>>([])
  ).pipe(
    Effect.flatMap((intents) =>
      Effect.forEach(intents, (intent) =>
        Effect.sync(() => narrowSet.add(intent)).pipe(
          Effect.andThen(inbox.subscribe(intentToTarget(intent))),
        ),
      ).pipe(
        Effect.as(intents),
        Effect.catch((err) => logType1Failure(err).pipe(Effect.as(intents))),
      ),
    ),
    Effect.catch((err) =>
      logType1Failure(err).pipe(Effect.as([] as ReadonlyArray<SubscribeIntent>)),
    ),
  )

interface SeedDeps {
  readonly inbox: MessageInbox
  readonly narrowSet: NarrowSet
  readonly parsed: ParsedEnv
  readonly loggerLayer: Layer.Layer<never>
}

/**
 * Apply `COMMY_SUBSCRIBE` to a bot exactly once in its life, at the mint.
 *
 * Graeme's ruling (2026-07-20): "nix is only bootstrapping the bot account —
 * the bot owns it once it exists." So the tokens seed a bot's subscriptions and
 * are then never consulted again — not on resume, not on reconnect. From the
 * seeding onwards the subscriptions live in the realm under the seat's own
 * principal and change only when the agent itself subscribes or unsubscribes.
 * Editing `COMMY_SUBSCRIBE` for a bot that already exists does nothing, BY
 * DESIGN: that cross-session ambiguity — the same value read at two launches of
 * one bot, indistinguishable from the bot's own runtime changes — is precisely
 * what is being removed.
 *
 * Called wherever the mint actually happens, which differs by mode and is why
 * this takes an already-acquired identity rather than binding for itself. A
 * persistent bot mints at the boot acquire. An ephemeral seat mints on its first
 * bind, which is at boot when `COMMY_SUBSCRIBE` gives it something to hold and
 * otherwise on its first attribution-producing call — so a seat whose session id
 * had not arrived by boot still gets seeded, rather than half-seeded into a
 * client-side filter over a stream it is not subscribed to.
 *
 * The ORIGIN of the bind is the whole test, and the realm answers it as a
 * by-product of acquiring — no local bookkeeping is consulted, and none is
 * kept. An already-existing bot is never seeded, whatever it is or is not
 * subscribed to. Graeme's ruling (2026-07-31) settled the one case that looked
 * like it needed more than this: a bot that comes out of an upgrade with no
 * subscriptions of its own is LEFT empty rather than bootstrapped, because a
 * bot that wants subscriptions can subscribe — which is the same charter read
 * from the other end. That removes the only reason to record what has been
 * seeded before, so nothing is recorded.
 *
 * Both diagnostics live here rather than at the call sites, so the two mint
 * paths cannot drift into saying different things about the same decision.
 */
const seedSubscriptionsOnMint = (
  acquired: AcquiredIdentity,
  deps: SeedDeps,
): Effect.Effect<ReadonlyArray<SubscribeIntent>, SubscribeTokenError | BindError | InboxError> =>
  deps.parsed.subscribe === undefined
    ? Effect.succeed([])
    : acquired.origin === 'existing'
      ? // The one positive trace that the value was read and deliberately not
        // applied. It is what the old "no applied line means you have found a
        // clobbered COMMY_SUBSCRIBE" diagnostic becomes: absence no longer
        // carries that meaning, because a bot past its bootstrap never emits
        // the applied line again.
        Effect.logInfo(
          `commy plugin: COMMY_SUBSCRIBE not applied — ${acquired.identity.name} already ` +
            `exists and owns its subscriptions. Editing COMMY_SUBSCRIBE for a bot that ` +
            `already exists has no effect; change its subscriptions through the bot.`,
        ).pipe(Effect.provide(deps.loggerLayer), Effect.as<ReadonlyArray<SubscribeIntent>>([]))
      : subscribeFromEnv(deps.inbox, deps.narrowSet, deps.parsed).pipe(
          // Deliberately silent on an empty set, rather than warning. The
          // process cannot distinguish a seat that wanted no subscriptions from
          // one whose value was destroyed upstream — the operator's intent is
          // gone by the time the value arrives here — so an empty-set warning
          // would fire on the majority of perfectly healthy interactive boots
          // while telling the one broken seat nothing it could act on. A line
          // that is almost always noise trains the reader to skip it, which is
          // how the next silent fault gets to hide. The invariant that stops the
          // clobber recurring is pinned in the launcher manifest test, not here.
          Effect.tap((intents) =>
            intents.length === 0
              ? Effect.void
              : Effect.logInfo(
                  `commy plugin: applied ${intents.length} boot-time subscribe target(s): ${intents.map(intentToToken).join(', ')}`,
                ).pipe(Effect.provide(deps.loggerLayer)),
          ),
        )

/**
 * Default boot-time channel/thread catch-up window for persistent bots.
 * 4 hours covers overnight downtime without flooding the
 * model on a busy channel. Overridable per-deployment via the
 * `COMMY_CATCHUP_WINDOW_SECONDS` env var; set to 0 to disable.
 */
const DEFAULT_CATCHUP_WINDOW_SECONDS = 4 * 3600

const buildIdentityCache = (
  adapter: Pick<AgentComms, 'identity'>,
  botName: BotName | undefined,
  ephemeralOnAcquire?: (
    acquired: AcquiredIdentity,
    project: ProjectSlug | undefined,
    sessionId: SessionId,
  ) => Effect.Effect<void>,
): Effect.Effect<IdentityCache> => {
  if (botName !== undefined) {
    return createEnsureBound({
      acquire: adapter.identity.acquire,
      name: botName,
    }).pipe(Effect.map((ensureBound) => createSingleIdentityCache({ ensureBound })))
  }
  return createEphemeralIdentityCache({
    acquire: adapter.identity.acquire,
    release: adapter.identity.release,
    ...(ephemeralOnAcquire !== undefined ? { onAcquire: ephemeralOnAcquire } : {}),
  })
}

/**
 * How long boot waits for the realm's editing setting. The probe runs before
 * the MCP handshake, which has to finish inside the host's startup timeout —
 * Claude Code's `MCP_TIMEOUT`, 30 seconds by default. A host that gives up
 * first caches the failure for the rest of its session.
 */
const EDITING_PROBE_TIMEOUT = Duration.seconds(5)

/** A seat with a bot name retries a realm it cannot reach for as long as it runs. */
const signInRetrySchedule = Schedule.min([
  Schedule.exponential(Duration.millis(250)),
  Schedule.spaced(Duration.seconds(30)),
])

const isTransientIdentityFailure = (err: EnsureBoundError): boolean =>
  err instanceof IdentityError && err.transient

/** A boot-time sign-in retries a realm it cannot reach for as long as the seat runs. */
const retryWhileUnreachable = <A, R>(
  signIn: Effect.Effect<A, EnsureBoundError, R>,
  attempt: string,
): Effect.Effect<A, EnsureBoundError, R> =>
  signIn.pipe(
    Effect.tapError((err) =>
      isTransientIdentityFailure(err)
        ? Effect.logWarning(`commy plugin: ${attempt} could not reach the realm: ${err.message}`)
        : Effect.void,
    ),
    Effect.retry({ schedule: signInRetrySchedule, while: isTransientIdentityFailure }),
  )

/**
 * The plugin's boot program as ONE composed Effect,
 * from parse → identity → tools → pump, run at a single
 * `runMain` edge. Services (substrate adapter, cursor store,
 * ConfigProvider, logger) arrive through the app Layer;
 * {@link ProgramParams} carries the remaining per-run knobs.
 *
 * Boot sequence per the canonical V1 design:
 *   1. parseEnv          — required minter creds, optional bot name +
 *                          subscribe list + project override, from the
 *                          ambient ConfigProvider set at the app edge.
 *   2. SubstrateAdapter  — the driven adapter, from context. Its
 *                          `close()` is a layer finalizer, so teardown
 *                          drops out of this program.
 *   3. projectForCwd     — per-call project resolver:
 *                          COMMY_PROJECT > caller-cwd git remote
 *                          basename > git root basename > the launch
 *                          directory's project > undefined.
 *   4. narrowSet + mcp + notifier + resolveNow — built before the cache
 *                          so the ephemeral `onAcquire` callback closes
 *                          over them (Type-2 defaults need narrowSet;
 *                          mentions catch-up needs notifier +
 *                          cursorStore + now).
 *   5. buildIdentityCache — single (persistent) or ephemeral (1-slot,
 *                          release-then-acquire across session_id
 *                          transitions).
 *   6. release finalizer — gated on `boundIdentityIds().size > 0`.
 *                          LIFO ordering: it runs AFTER pump-cancel
 *                          (registered later) and BEFORE the substrate
 *                          `close()` finalizer (the outer layer scope),
 *                          giving cancel-pump → release → close.
 *   7. registerTools     — wire the cache + projectForCwd into the MCP
 *                          tool surface.
 *   8. mcp.connect       — bind to the supplied transport (stdio in prod).
 *                          Nothing before it waits on the realm for longer
 *                          than EDITING_PROBE_TIMEOUT.
 *   9. persistent sign-in (botName set) — acquire, retrying a realm it
 *                          cannot reach for as long as the seat runs, then
 *                          Type-1 defaults, the COMMY_SUBSCRIBE seed, and
 *                          the mentions + channels catch-up. A rejection
 *                          writes the canonical diagnostic and FAILS with
 *                          BootError — runMain's teardown maps that to
 *                          exit 1.
 *  10. ephemeral sign-in (COMMY_SUBSCRIBE set) — mint
 *                          `cc-[<project>-]<sid>` on the same retry
 *                          schedule; the mint's onAcquire applies the
 *                          tokens. A rejection logs and leaves the seat
 *                          deaf until it acts. An ephemeral seat with no
 *                          tokens skips this: its first attribution-
 *                          producing call mints lazily.
 *  11. startEventPump    — filter inbound events through the narrowSet,
 *                          dispatch via the notifier. The pump is a
 *                          daemon, so a `pump.cancel` finalizer stops it
 *                          on scope unwind (signal interrupt under
 *                          runMain, or natural stream end).
 */
export const makeProgram = (
  params: ProgramParams = {},
): Effect.Effect<
  void,
  BootError | EnvConfigError | SubscribeTokenError | InboxError,
  | SubstrateAdapter
  | CursorStoreTag
  | SubscriptionStoreTag
  | CallHandOverTag
  | QueueStateStoreTag
  | SessionIdTag
  | ResumeOutcomeTag
  | SessionBinderTag
  | FileSystem.FileSystem
  | ChildProcessSpawner.ChildProcessSpawner
> =>
  Effect.scoped(
    Effect.gen(function* () {
      const parsed = yield* parseEnv
      const adapter = yield* SubstrateAdapter
      const cursorStore = yield* CursorStoreTag
      const subscriptionStore = yield* SubscriptionStoreTag
      // The one shared session-id deferred. Setters below fill it;
      // sibling seats' awaiters (Store / restore) read it. Every setter is
      // opportunistic and additive — none load-bearing alone; the first source
      // to arrive wins. Boot feeder first: when CC injects CLAUDE_CODE_SESSION_ID
      // into the MCP child env at spawn (observed on 2.1.201, but not assumed
      // always present), this fills the deferred at boot with zero agent action
      // — the ONLY zero-action source, so it is what closes the resumed
      // listen-only case WHEN present. Absent/non-UUID → no-op; an acting seat
      // still fills it via the per-tool-call feeder below, but a pure-listen
      // seat with no boot-env source keeps the gap until another zero-action
      // source exists. Idempotent first-writer-wins.
      const sessionIdDeferred = yield* SessionIdTag
      // The queue-resume verdict the ephemeral catch-up gates on. Completed by
      // the adapter's resume wiring (false for a fresh/dead queue, true when the
      // surviving queue replayed the backlog); read by the catch-up that the
      // ephemeral onAcquire hook below starts.
      const resumeOutcome = yield* ResumeOutcomeTag
      const queueStateStore = yield* QueueStateStoreTag
      yield* Effect.flatMap(
        readBootSessionId,
        Option.match({
          onNone: () => Effect.void,
          onSome: (sessionId) => Deferred.succeed(sessionIdDeferred, sessionId).pipe(Effect.asVoid),
        }),
      )
      // Report "there is nothing to resume" HERE, at the earliest point the
      // answer is knowable, rather than leaving it to the producer alone.
      //
      // The ephemeral `onAcquire` below runs the catch-up inline only when the
      // verdict is already in, and forks it otherwise. Reporting early lets a
      // fresh session's catch-up run inline, so its replayed mentions reach the
      // caller ahead of the tool result that triggered the mint.
      //
      // An absent queue-state is a complete answer on its own: with nothing
      // persisted there is no surviving queue, so no replay can happen and the
      // catch-up fallback is the right path. A PRESENT queue-state is NOT an
      // answer — whether that queue is still alive is only knowable by polling
      // it — so this stays silent there and the producer reports as before. The
      // deferred is first-write-wins, so the producer's own report is a harmless
      // no-op whenever this one fired first.
      //
      // Reading the store also cannot clobber a resume candidate:
      // `onQueueRegister`'s guard treats a completed verdict as licence to
      // replace the persisted state wholesale, but this only completes it in the
      // branch where there was nothing persisted to protect.
      const reportNothingToResume: Effect.Effect<void> =
        parsed.botName !== undefined
          ? Effect.void
          : Deferred.poll(sessionIdDeferred).pipe(
              Effect.flatMap(
                Option.match({
                  // No session id at boot means no bind can happen at boot
                  // either (the cache hands back its unbound stub), so nothing
                  // can park on the verdict and the producer keeps it.
                  onNone: () => Effect.void,
                  onSome: (awaitId) =>
                    Effect.flatMap(awaitId, (sessionId) =>
                      queueStateStore.read(sessionId).pipe(
                        Effect.map(Option.isNone),
                        // An unreadable store is treated as fresh, matching
                        // `resumeQueue`'s own best-effort degrade.
                        Effect.orElseSucceed(() => true),
                        Effect.flatMap((nothingPersisted) =>
                          nothingPersisted
                            ? Deferred.succeed(resumeOutcome, false).pipe(Effect.asVoid)
                            : Effect.void,
                        ),
                      ),
                    ),
                }),
              ),
            )
      yield* reportNothingToResume
      // Per-tool-call feeder: every call that carries a session_id hands it
      // here. Idempotent — after the first writer the rest return false.
      const feedSessionId = (sessionId: SessionId): Effect.Effect<void> =>
        Deferred.succeed(sessionIdDeferred, sessionId).pipe(Effect.asVoid)
      // The download/upload tool builders execute against this filesystem,
      // captured once from context (NodeServices.layer, provided in the
      // app layer) instead of self-providing a platform layer per call.
      const fs = yield* FileSystem.FileSystem
      const callHandOver = yield* CallHandOverTag
      yield* callHandOver.sweep.pipe(
        Effect.catch((error) =>
          Effect.logWarning(`commy plugin: could not sweep abandoned calls: ${error.message}`),
        ),
        Effect.forkScoped,
      )
      // COMMY_DOWNLOAD_DIR, when set, roots download_file's per-download temp
      // dir in a directory the caller can Read (its scratchpad) instead of
      // $TMPDIR. A set-but-missing/non-directory base is operator misconfig —
      // validate once here at boot and fail loudly rather than per-call.
      // COMMY_UPLOAD_DIR is the root upload_file may read under, validated the
      // same way.
      for (const [name, base] of [
        ['COMMY_DOWNLOAD_DIR', parsed.downloadDir],
        ['COMMY_UPLOAD_DIR', parsed.uploadDir],
      ] as const) {
        if (base !== undefined) {
          const baseStat = yield* fs.stat(base).pipe(Effect.option)
          if (Option.isNone(baseStat) || baseStat.value.type !== 'Directory') {
            return yield* envConfigError([
              `${name} is set to ${base} but is not an existing directory`,
            ])
          }
        }
      }
      // Diagnostics route to STDERR via the logger layer provided at the
      // program edge — STDOUT is the MCP JSON-RPC channel and must stay
      // pristine. onAcquire (cache edge) self-provides this same layer.
      const loggerLayer = params.loggerLayer ?? stderrLoggerLayer
      // The default git probe runs on the node command executor; capture it
      // once from context (provided by NodeServices.layer) and provide it to
      // the probe so the per-call resolver below stays `R = never` — the tool
      // boundary (`runEdge`) runs effects with no remaining requirements.
      const spawner = yield* ChildProcessSpawner.ChildProcessSpawner
      const readGitContext =
        params.readGitContext ??
        ((cwd: string) =>
          defaultReadGitContext(cwd).pipe(
            Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner),
          ))
      // Catch-up is non-fatal: a transient substrate hiccup — or a defect
      // such as the memory adapter's id-strict history throwing
      // UnknownChannel — must not refuse boot. `catchAllCause` so a defect
      // is logged and swallowed too.
      const logCatchUpFailure =
        (label: string) =>
        (cause: Cause.Cause<CatchUpError>): Effect.Effect<void> =>
          Effect.logError(`commy plugin: ${label} catch-up failed: ${Cause.pretty(cause)}`)
      // A settings signal that cannot be delivered leaves the seat on a stale
      // tool list until it reconnects — degraded, not broken, because the
      // `editing-disabled` arm still refuses legibly. Log and carry on rather
      // than taking the pump down over a notification.
      const logSettingsFailure =
        (label: string) =>
        (cause: Cause.Cause<never>): Effect.Effect<void> =>
          Effect.logWarning(`commy plugin: ${label} failed: ${Cause.pretty(cause)}`)
      // Project resolver. Operator override (COMMY_PROJECT) is authoritative;
      // otherwise derive from the calling session's cwd at call time, or from
      // the launch directory for a bind at boot.
      const projectForCwd = (
        cwd: string | undefined,
      ): Effect.Effect<Option.Option<ProjectSlug>> => {
        if (parsed.project !== undefined) return Effect.succeedSome(parsed.project)
        if (cwd === undefined) return Effect.succeedNone
        return deriveProject({ cwd, readGitContext })
      }
      const launchProject = Option.getOrUndefined(yield* projectForCwd(params.launchCwd))
      // A call whose cwd names no project, because the seat's shell has left
      // its checkout or the host sent no cwd, still belongs to the project the
      // seat was launched in.
      const projectForCall = (cwd: string | undefined): Effect.Effect<Option.Option<ProjectSlug>> =>
        projectForCwd(cwd).pipe(
          Effect.map(Option.orElse(() => Option.fromNullishOr(launchProject))),
        )

      // Sample the realm-wide editing switch once, before the tool list is
      // built, so a seat on a realm with editing off is never offered
      // `edit_message`. Sampled here rather than held as a static capability
      // because an administrator can flip it at runtime: this answer is good
      // until the seat reconnects, and the `editing-disabled` arm of
      // `MessageEditRefused` is the deliberate backstop for the window where
      // the list has gone stale. That arm is not made redundant by this gate.
      //
      // FAIL OPEN. A probe that fails (network blip, rate limit) presents the
      // tool. Hiding a working capability because of a transient error is the
      // worse failure of the two: the tool still refuses legibly if editing
      // really is off, whereas a wrongly-hidden tool is simply gone with no
      // way for the caller to discover why. Do not make this fatal.
      const canEditMessages = yield* adapter.publisher.editingAvailable().pipe(
        Effect.timeout(EDITING_PROBE_TIMEOUT),
        Effect.catch((error) =>
          Effect.logWarning(
            `commy plugin: could not read the realm's message-editing setting (${error.message}); offering edit_message and letting the substrate refuse if it is off`,
          ).pipe(Effect.as(true)),
        ),
      )

      const narrowSet = createNarrowSet()
      const mcp = buildMcpServer()
      const notifier = params.notifier ?? channelNotifier(mcp)

      // Ephemeral-mode Type-2 default subs. Undefined in
      // persistent mode (which registers Type-1 defaults at boot instead).
      const registerType2Defaults =
        parsed.botName === undefined
          ? createType2DefaultsOnAcquire(narrowSet, adapter.inbox)
          : undefined

      // Rebuild this seat's narrow set from the realm, narrowed by whatever
      // topic-level intents were recorded for it. See `restoreSubscriptions` for
      // why those two sources and no others.
      //
      // Forked, never awaited inline. The ephemeral record's read parks on the
      // shared session id, and a host that injects none leaves that id
      // unarrived until the seat itself acts — an inline await would hold boot
      // there. A pinned bot's record is keyed on its bot name and so does not
      // park, but it still forks: it re-subscribes, which binds, and nothing on
      // the boot fiber should wait on a substrate round-trip it does not need.
      //
      // Re-subscribing is realm state under the seat's own principal, so the
      // seat's naming inputs have to be in context for the bind to resolve.
      const persistedTopicIntents: PersistedTopicIntents = subscriptionStore.read()
      // A write before the rebuild has loaded would put the boot-time set over
      // the record the rebuild is about to read.
      const narrowSetRebuilt = yield* Deferred.make<void>()
      const rebuildNarrowSet: Effect.Effect<void> = (
        parsed.botName === undefined
          ? Deferred.await(sessionIdDeferred).pipe(Effect.asSome)
          : Effect.succeedNone
      ).pipe(
        Effect.flatMap((sessionId: Option.Option<SessionId>) =>
          withSessionContext(
            restoreSubscriptions({
              persisted: persistedTopicIntents,
              isBound: () => identityCache.boundIdentityIds().size > 0,
              narrowSet,
              inbox: adapter.inbox,
            }),
            {
              sessionId: Option.getOrUndefined(sessionId),
              project: launchProject,
              mayTakeSeat: false,
            },
          ),
        ),
        Effect.catch((err) =>
          // Load anyway on failure, with no base: the narrow set is buffering
          // and something has to end that window, or a seat that could not
          // reach the realm journals deltas nothing ever replays.
          Effect.logError(
            `commy plugin: could not rebuild the subscription set: ${Predicate.isError(err) ? err.message : String(err)}`,
          ).pipe(Effect.andThen(Effect.sync(() => narrowSet.load(Option.none())))),
        ),
        Effect.provide(loggerLayer),
        Effect.ensuring(Deferred.succeed(narrowSetRebuilt, undefined)),
      )
      const seedDefaults = (project: ProjectSlug | undefined): Effect.Effect<void> =>
        registerType2Defaults !== undefined ? registerType2Defaults(project) : Effect.void
      // Seed the acquire-gated Type-2 defaults for a fresh session (store absent).
      // Restore-free and store-gated, so it never rehydrates a resumed set. On a
      // corrupt store, fall back to fresh defaults rather than strand the session.
      const seedIfFresh = (
        sessionId: SessionId,
        project: ProjectSlug | undefined,
      ): Effect.Effect<void> =>
        parsed.botName !== undefined
          ? Effect.void
          : seedDefaultsIfFresh(
              { subscriptionStore, registerDefaults: seedDefaults },
              project,
            ).pipe(
              Effect.catch((err) =>
                Effect.logError(
                  `commy plugin: subscription seed check failed for ${sessionId}: ${Predicate.isError(err) ? err.message : String(err)}`,
                ).pipe(Effect.andThen(seedDefaults(project))),
              ),
              Effect.provide(loggerLayer),
            )
      // Seed a fresh session's defaults on the first action carrying this
      // session_id. Restore is no longer entangled here — it is boot-forked
      // (`restoreOnResume`) off the shared session-id `Deferred`, so this path is
      // seed-only. Store-gated and idempotent, so it needs no once-per-session
      // memo: a resumed session (store present) gets nothing from here.
      const ensureSessionSubscriptions = (
        sessionId: SessionId,
        project: ProjectSlug | undefined,
      ): Effect.Effect<void> => seedIfFresh(sessionId, project)
      // Persisting is best-effort. A disk hiccup logs but never fails the call.
      const writeTopicRecord: Effect.Effect<void> = Deferred.await(narrowSetRebuilt).pipe(
        Effect.andThen(persistSubscriptions(subscriptionStore, narrowSet)),
        Effect.catch((err) =>
          Effect.logError(
            `commy plugin: subscription persist failed: ${Predicate.isError(err) ? err.message : String(err)}`,
          ),
        ),
        Effect.provide(loggerLayer),
      )
      // An ephemeral seat's record is keyed on its session id, and
      // subscribe/unsubscribe do not read the one they carry, so poll the shared deferred
      // rather than await it — write the snapshot only when the id is already
      // known (fed by the boot-env feeder or a prior hooked call), no-op
      // otherwise. Awaiting instead would park the user's call on a
      // subscribe-first seat whose id no source has delivered.
      const persistSessionSubscriptions: Effect.Effect<void> =
        parsed.botName !== undefined
          ? writeTopicRecord
          : Deferred.poll(sessionIdDeferred).pipe(
              Effect.flatMap(
                Option.match({ onNone: () => Effect.void, onSome: () => writeTopicRecord }),
              ),
            )

      // The COMMY_SUBSCRIBE bootstrap, ready for whichever path mints this
      // seat's bot. See `seedSubscriptionsOnMint`.
      const seedDeps: SeedDeps = {
        inbox: adapter.inbox,
        narrowSet,
        parsed,
        loggerLayer,
      }

      // The history catch-up for an ephemeral seat, run once the queue-resume
      // verdict is in. A surviving queue (true) means the pump is replaying the
      // whole downtime backlog natively — messages, reactions, mentions — so
      // running REST catch-up too would double-deliver every missed message.
      // Only a dead or absent queue (false) falls back to history: mentions
      // (cursor-bounded) plus channels and threads (window-bounded) over the
      // seat's runtime intents. Reactions are unrecoverable via history — the
      // accepted >24h-downtime limit.
      const catchUpUnlessReplayed = (
        acquired: AcquiredIdentity,
        queueReplayed: boolean,
      ): Effect.Effect<void> =>
        Effect.suspend(() => {
          if (queueReplayed) return Effect.void
          const identityId = acquired.identity.id
          const windowSeconds = parsed.catchupWindowSeconds ?? DEFAULT_CATCHUP_WINDOW_SECONDS
          const catchUpIntents = narrowSet.intents()
          return catchUpMentions({
            cursorStore,
            inbox: adapter.inbox,
            identityId,
            notifier,
          }).pipe(
            Effect.catchCause(logCatchUpFailure('ephemeral mentions')),
            Effect.andThen(
              windowSeconds > 0 && catchUpIntents.length > 0
                ? catchUpChannels({
                    intents: catchUpIntents,
                    history: adapter.history,
                    notifier,
                    botIdentityId: identityId,
                    windowSeconds,
                  }).pipe(Effect.catchCause(logCatchUpFailure('ephemeral channels')))
                : Effect.void,
            ),
          )
        }).pipe(Effect.provide(loggerLayer))

      // A catch-up still waiting on the verdict outlives the acquire that
      // started it, so it runs in the program's scope. Only the latest mint's
      // catch-up may run: a re-mint while one waits would otherwise wake both
      // on the same verdict and deliver the history twice.
      const programScope = yield* Effect.scope
      const waitingCatchUp = yield* Ref.make(Option.none<Fiber.Fiber<void>>())
      const startCatchUp = (acquired: AcquiredIdentity): Effect.Effect<void> =>
        Ref.getAndSet(waitingCatchUp, Option.none()).pipe(
          Effect.flatMap(
            Option.match({
              onNone: () => Effect.void,
              onSome: (fiber) => Effect.asVoid(Fiber.interrupt(fiber)),
            }),
          ),
          Effect.andThen(Deferred.poll(resumeOutcome)),
          Effect.flatMap(
            Option.match({
              onSome: (verdict) =>
                Effect.flatMap(verdict, (queueReplayed) =>
                  catchUpUnlessReplayed(acquired, queueReplayed),
                ),
              onNone: () =>
                Deferred.await(resumeOutcome).pipe(
                  Effect.flatMap((queueReplayed) => catchUpUnlessReplayed(acquired, queueReplayed)),
                  Effect.forkIn(programScope),
                  Effect.flatMap((fiber) => Ref.set(waitingCatchUp, Option.some(fiber))),
                ),
            }),
          ),
        )

      // Ephemeral-mode post-acquire hook: seed this bot's `COMMY_SUBSCRIBE`
      // bootstrap if this is its mint, seed the narrow set on the first action
      // of this session_id, then start the catch-up. The cache runs this via
      // ensure-bound's own runtime edge; the composed Effect self-provides the
      // logger so diagnostics stay off the MCP STDOUT channel. Undefined in
      // persistent mode (which uses its own post-acquire catch-up below).
      //
      // The catch-up runs inline when the resume verdict is already in, so a
      // replayed mention reaches the caller ahead of its tool result. While
      // the verdict is pending it is forked, never awaited. A seat resuming a
      // stored queue gets that verdict only from the events producer, which
      // starts after the boot-time sign-in, so a sign-in that waited for it
      // would never let the producer start.
      const ephemeralOnAcquire =
        parsed.botName === undefined
          ? (
              acquired: AcquiredIdentity,
              project: ProjectSlug | undefined,
              sessionId: SessionId,
            ): Effect.Effect<void> =>
              // The bootstrap runs FIRST and its failures are logged rather
              // than raised: this hook rides the caller's acquire, and a
              // substrate hiccup applying a boot-time token must not refuse the
              // tool call that happened to trigger the mint. It has to precede
              // the catch-up, which skims the narrow set this seeds.
              seedSubscriptionsOnMint(acquired, seedDeps).pipe(
                Effect.catch((err) =>
                  Effect.logError(
                    `commy plugin: COMMY_SUBSCRIBE seeding failed at mint: ${Predicate.isError(err) ? err.message : String(err)}`,
                  ),
                ),
                Effect.provide(loggerLayer),
                Effect.andThen(ensureSessionSubscriptions(sessionId, project)),
                Effect.andThen(startCatchUp(acquired)),
              )
          : undefined

      const identityCache = yield* buildIdentityCache(adapter, parsed.botName, ephemeralOnAcquire)

      // Close the mint seam. From here a write that reaches `boundHttp` on an
      // unbound seat binds through the cache, under the calling session's own
      // context — the same `ensureBound` the tool layer used to invoke by
      // name, now reached because the port asked rather than because a list
      // said so.
      //
      // `currentSessionContext` is read, never awaited: a call with no session
      // id resolves to the cache's unbound stub, which fails immediately with
      // UnboundEphemeralSession. Nothing here can park a caller waiting for an
      // identity to arrive.
      yield* installBinder(yield* SessionBinderTag, binderFor(identityCache))

      // Release-on-shutdown finalizer. Registered
      // before the pump-cancel finalizer, so LIFO teardown runs
      // pump-cancel → release; the substrate `close()` (outer layer scope)
      // then runs last. Gated on the acquisition state: an
      // ephemeral session that never acquired has nothing to release.
      //
      // Persistent mode (COMMY_BOT_NAME set) releases with
      // `{ persistent: true }` so the substrate keeps the pinned bot active.
      // Ephemeral seats deactivate.
      const releasePersistent = parsed.botName !== undefined
      yield* Effect.addFinalizer(() =>
        identityCache.boundIdentityIds().size > 0
          ? raceReleaseAgainstTimeout(
              adapter.identity.release({ persistent: releasePersistent }),
              RELEASE_TIMEOUT_MS,
            )
          : Effect.void,
      )

      // Boot-time subscribe now binds: a subscription and its events queue are
      // realm state under the seat's own principal, so the seam needs this
      // seat's naming inputs in the fiber-local context the bind reads.
      //
      // POLLED, NEVER AWAITED, and the ordering is what makes that sound rather
      // than lucky: the boot-env feeder completes this deferred above (the
      // `readBootSessionId` step), so by the time boot reaches here the only
      // zero-action source has already fired. There is no race left to lose, so
      // an await would buy nothing — and would cost everything, because this
      // runs on the BOOT fiber. Parking here would leave the MCP child never
      // finishing boot: a hang, not a seat that is merely deaf.
      const bootSessionId = yield* Deferred.poll(sessionIdDeferred).pipe(
        Effect.flatMap(
          Option.match({
            onNone: () => Effect.succeedNone,
            onSome: (awaitId) => Effect.asSome(awaitId),
          }),
        ),
      )
      // Two mint paths, one bootstrap, and boot's job differs between them.
      //
      // PERSISTENT: the sign-in after the handshake IS the mint, and there is
      // no post-acquire hook, so `signInPersistentSeat` seeds it —
      // after the Type-1 defaults, which are a separate, per-boot concern
      // (they are computed from the project slug, not read from
      // COMMY_SUBSCRIBE, and a pane depends on them being re-registered every
      // boot).
      //
      // EPHEMERAL: the mint runs `ephemeralOnAcquire`, which seeds. All boot has
      // to do is TRIGGER that mint, and only when COMMY_SUBSCRIBE gives the seat
      // something to hold — receiving needs a queue and a queue needs a
      // principal, so a seat asked to hold subscriptions needs an identity at
      // boot. `signInEphemeralSeat` triggers it after the handshake, as the
      // persistent sign-in does. A seat asked to hold nothing must NOT mint at
      // boot; it stays identity-free until it acts.
      const withBootSubscribeContext = (
        seed: Effect.Effect<
          ReadonlyArray<SubscribeIntent>,
          SubscribeTokenError | InboxError | BindError
        >,
      ) =>
        withSessionContext(seed, {
          sessionId: Option.getOrUndefined(bootSessionId),
          project: launchProject,
          mayTakeSeat: false,
        }).pipe(
          // A seat with no way to bind cannot hold subscriptions at all: it has
          // no session id to name its bot after, or the realm refused the bind.
          // Log what was lost and carry on serving: deaf is the accepted outcome
          // here (the residual gap Graeme's 2026-07-05 ruling names), a dead MCP
          // child is not. The seeding is not lost with it: an ephemeral seat
          // that could not bind at boot still seeds when its first action mints
          // it.
          Effect.catchIf(isBindError, (cause) =>
            Effect.logWarning(
              `commy plugin: boot-time subscribe could not bind an identity, so no ` +
                `subscriptions were applied yet — this seat will not receive channel traffic ` +
                `until it acts. ${Predicate.isError(cause) ? cause.message : String(cause)}`,
            ).pipe(Effect.provide(loggerLayer), Effect.as<ReadonlyArray<SubscribeIntent>>([])),
          ),
        )

      // Start journaling subscribe/unsubscribe deltas now, before a tool call
      // can mutate, so a delta racing the rebuild below is replayed onto its
      // result rather than clobbered by it. A boot-time sign-in seeds after
      // this, and its seed is replayed the same way. Both modes buffer, because
      // both rebuild.
      narrowSet.beginBuffering()

      const toolsCache = registerTools(mcp, {
        adapter,
        identityCache,
        narrowSet,
        projectForCwd: projectForCall,
        ensureSessionSubscriptions,
        persistSessionSubscriptions,
        feedSessionId,
        // A persistent seat's identity does not depend on the calling session,
        // so a hand-over it cannot read is no reason to refuse the call.
        takeHandOver:
          parsed.botName === undefined
            ? callHandOver.take
            : (meta) => callHandOver.take(meta).pipe(Effect.orElseSucceed(() => Option.none())),
        canEditMessages,
        downloadFile: (ref) =>
          Effect.gen(function* () {
            const result = yield* adapter.downloadFile(ref)
            // A fresh unique temp dir per download — rooted at the validated
            // COMMY_DOWNLOAD_DIR base when set, else $TMPDIR. Because the dir is
            // created fresh each call, the attachment-derived basename can never
            // clobber an existing file or follow a planted symlink.
            const dir = yield* fs.makeTempDirectory(
              parsed.downloadDir === undefined
                ? { prefix: 'commy-dl-' }
                : { directory: parsed.downloadDir, prefix: 'commy-dl-' },
            )
            const filePath = join(dir, result.filename)
            yield* fs.writeFile(filePath, result.data)
            return { filePath, contentType: result.contentType, size: result.data.byteLength }
          }),
        upload: (path) =>
          Effect.gen(function* () {
            // Resolve symlinks and `..` on both sides before comparing, so a
            // link planted inside the root cannot lead out of it.
            const refuse = (why: string) =>
              new AttachmentError({ operation: 'upload', cause: new Error(`upload_file: ${why}`) })
            if (parsed.uploadDir === undefined) {
              return yield* refuse(
                'uploads are disabled — the operator has not set COMMY_UPLOAD_DIR',
              )
            }
            const root = yield* fs.realPath(parsed.uploadDir)
            const real = yield* fs.realPath(path)
            const fromRoot = relative(root, real)
            if (fromRoot === '..' || fromRoot.startsWith(`..${sep}`) || isAbsolute(fromRoot)) {
              return yield* refuse(`${path} is outside the operator's COMMY_UPLOAD_DIR`)
            }
            const data = yield* fs.readFile(real)
            const result = yield* adapter.uploadFile(basename(path), data)
            return {
              reference: result.reference,
              filename: result.filename,
              size: data.byteLength,
            }
          }),
      })

      if (params.transport !== undefined) {
        const transport = params.transport
        yield* Effect.promise(() => mcp.connect(transport))
      }

      // V1: pump uses a single bot-id getter (the 1-slot cache).
      const getBotIdentityId = () => {
        const ids = identityCache.boundIdentityIds()
        return ids.size === 0 ? undefined : ids.values().next().value
      }

      // Persistent mode (COMMY_BOT_NAME set): sign in after the handshake, so
      // the host has its tool list whatever state the realm is in — a host
      // that times out the handshake caches the failure for its whole session.
      // A realm it cannot reach is retried for as long as the seat runs; a
      // rejection still ends the server, so a misconfigured concierge dies
      // loudly rather than sitting deaf. The single-identity cache ignores the
      // session_id.
      const signInPersistentSeat = (botName: BotName) =>
        Effect.gen(function* () {
          const ensureBound = yield* identityCache.ensureBoundFor(undefined)
          const acquired = yield* retryWhileUnreachable(
            ensureBound(),
            `acquire("${botName}")`,
          ).pipe(
            // `ensureBound()` is the acquire Effect (ensure-bound.ts). Squash the
            // whole Cause — typed acquire failure or an adapter defect — into the
            // BootError the operator must fix.
            Effect.catchCause((cause) => {
              const err = Cause.squash(cause)
              return Effect.fail(
                new BootError({ message: Predicate.isError(err) ? err.message : String(err) }),
              )
            }),
            Effect.tapError((bootErr) =>
              Effect.logError(`commy plugin: acquire("${botName}") failed: ${bootErr.message}`),
            ),
          )
          const type1Intents = yield* registerType1DefaultsOnBoot(
            adapter.inbox,
            narrowSet,
            parsed.project,
          )
          const subscribedIntents = yield* withBootSubscribeContext(
            seedSubscriptionsOnMint(acquired, seedDeps),
          )

          // Missed-mentions catch-up on persistent-mode resume +
          // boot-time channel/thread catch-up. Both non-fatal —
          // log + continue. Ephemeral mode runs the equivalent via onAcquire.
          const persistentBotId = acquired.identity.id
          yield* catchUpMentions({
            cursorStore,
            inbox: adapter.inbox,
            identityId: persistentBotId,
            notifier,
          }).pipe(Effect.catchCause(logCatchUpFailure('mentions')))

          const windowSeconds = parsed.catchupWindowSeconds ?? DEFAULT_CATCHUP_WINDOW_SECONDS
          const catchUpIntents = [...type1Intents, ...subscribedIntents]
          if (windowSeconds > 0 && catchUpIntents.length > 0) {
            yield* catchUpChannels({
              intents: catchUpIntents,
              history: adapter.history,
              notifier,
              botIdentityId: persistentBotId,
              windowSeconds,
            }).pipe(Effect.catchCause(logCatchUpFailure('channels')))
          }
        })

      // An ephemeral seat asked to hold subscriptions signs in at boot on the
      // persistent seat's schedule, so a realm that cannot answer yet, such as
      // one rate-limiting the mint, does not leave it deaf until it acts.
      //
      // The launch session id goes stale once a tool call moves the seat to a
      // new session, which can happen while the sign-in waits to retry. Taking
      // the seat back would release the new session's bot, so the sign-in
      // stands down instead: whichever session minted has seeded the
      // subscriptions.
      const signInEphemeralSeat = withBootSubscribeContext(
        retryWhileUnreachable(
          identityCache
            .ensureBoundIfUnclaimed(Option.getOrUndefined(bootSessionId), launchProject)
            .pipe(
              Effect.flatMap(
                Option.match({
                  onNone: () => Effect.void,
                  onSome: (ensureBound) => Effect.asVoid(ensureBound()),
                }),
              ),
            ),
          'boot-time sign-in',
        ).pipe(Effect.as<ReadonlyArray<SubscribeIntent>>([])),
      )

      // Started after a seat signs in: the stream decides at start
      // whether to synthesise mention events, from the identity bound then.
      const serve = Effect.gen(function* () {
        const pump = yield* startEventPump({
          inbox: adapter.inbox,
          notifier,
          getBotIdentityId,
          // No binding means the seat owns no events queue, so an event in hand
          // is not this seat's to filter — the same statement the producer makes
          // one layer down by idling instead of polling when `ownerHttp` refuses
          // (zulip/events.ts, `UnboundEphemeralSession`). Reached only if a
          // release lands between an event being produced and dispatched.
          match: (event) => {
            const botIdentityId = getBotIdentityId()
            return botIdentityId !== undefined && narrowSet.matches(event, botIdentityId)
          },
          // Populate the tools-side identity cache from inbound events so
          // `presence` / `post` mentions / `react` can resolve ids only ever
          // seen via a notification.
          rememberIdentity: toolsCache.rememberIdentity,
          // Advance the per-identity cursor on every observed mention so the
          // next resume's catch-up has an accurate "have-seen-up-to" mark.
          // Returns the write Effect for the pump to sequence;
          // its failures are swallowed because the advance is best-effort and
          // cursor writes are monotonic.
          onMention: (ts) => {
            const id = getBotIdentityId()
            if (id === undefined) return Effect.void
            return cursorStore.write(id, ts).pipe(Effect.ignoreCause)
          },
          // The boot-time `canEditMessages` sample above is only good until an
          // administrator moves it. Rebuild the tool list against the new value
          // and tell the client its list changed — without the notification the
          // seat holds a stale list until it reconnects, which for a persistent
          // seat can be days.
          //
          // This does not replace the `editing-disabled` arm of
          // `MessageEditRefused`: the two are complements. The arm still covers
          // the window between the flip and this signal arriving, and the
          // fail-open path above where the boot probe never answered.
          onRealmSettings: (settings) =>
            Effect.sync(() => toolsCache.setEditingAvailable(settings.editingAvailable)).pipe(
              Effect.andThen(
                Effect.promise(() => mcp.sendToolListChanged()).pipe(
                  Effect.catchCause(
                    logSettingsFailure(
                      `tools/list_changed after editing=${settings.editingAvailable}`,
                    ),
                  ),
                ),
              ),
            ),
        })
        // The pump is a daemon (forkDaemon) — not scope-tied — so an explicit
        // finalizer interrupts it on scope unwind (signal interrupt under
        // runMain, or natural stream end). Registered after the release
        // finalizer so LIFO teardown runs pump-cancel first.
        yield* Effect.addFinalizer(() => pump.cancel)

        // Boot-forked narrow-set rebuild, scope-tied. Asks the
        // realm what this seat is subscribed to and narrows the answer with its
        // recorded topic intents, then replays the deltas journaled since
        // `beginBuffering` so a subscribe racing the load is never lost. Never
        // awaited inline: an ephemeral seat's record parks on the shared session
        // id, and an unfilled id on a listen-only seat would otherwise block the
        // scope forever.
        yield* Effect.forkScoped(rebuildNarrowSet)

        yield* pump.done
      })

      // Block until either the event stream ends / the pump fatally parks
      // and is interrupted (the SIGINT/SIGTERM path), the persistent sign-in
      // is rejected, OR the MCP client disconnects. The pump is a daemon that
      // long-polls Zulip forever, so without the disconnect race a plain
      // client exit — which sends no signal — would block here and orphan
      // the server child. `raceFirst` interrupts the losing wait and the
      // scope then unwinds the finalizers (pump-cancel → release → close).
      yield* Effect.raceFirst(
        parsed.botName !== undefined
          ? signInPersistentSeat(parsed.botName).pipe(Effect.andThen(serve))
          : parsed.subscribe !== undefined
            ? signInEphemeralSeat.pipe(Effect.andThen(serve))
            : serve,
        params.shutdownSignal ?? Effect.never,
      )
    }),
  )

/**
 * Production app Layer: the substrate adapter (Zulip,
 * `close()` as a finalizer), the file-backed cursor store, the file-backed
 * subscription store, the per-call hand-over from the plugin's hook, the
 * shared session-id `Deferred`, and the stderr logger. Reads `HttpClient` +
 * `FileSystem` from context — the platform layers are fed in once at the
 * edge so the Zulip adapter and stores inject the held services
 * at construction rather than self-providing a layer per call. The
 * ConfigProvider is fed in the same way — built first, so
 * `ZulipAdapterLive`'s own `parseEnv` reads it during the layer build and
 * the program fiber inherits the same source.
 *
 * `SessionIdLive` is `provideMerge`d over the whole bundle so the one shared
 * `Deferred<SessionIdValue>` is built once and memoized to a single instance
 * for the whole MCP child: both the subscription store AND the Zulip adapter's
 * queue-state hooks capture that same deferred, and it is re-exported so the
 * program and every setter/awaiter reference it. Providing it separately to
 * each requirer would mint distinct deferreds — a setter would complete one
 * while awaiters block on another. `FileQueueStateStoreLive` is likewise
 * provided once (feeding the adapter's ephemeral persistence hooks), as is
 * `SessionBinderLive` (feeding the adapter's bind-on-demand seam).
 */
const AppLayer: Layer.Layer<
  | SubstrateAdapter
  | CursorStoreTag
  | SubscriptionStoreTag
  | CallHandOverTag
  | SessionIdTag
  | QueueStateStoreTag
  | ResumeOutcomeTag
  | SessionBinderTag,
  EnvConfigError,
  HttpClient.HttpClient | FileSystem.FileSystem
> = Layer.mergeAll(
  ZulipAdapterLive,
  FileCursorStoreLive,
  FileSubscriptionStoreLive,
  FileCallHandOverLive,
  stderrLoggerLayer,
).pipe(
  Layer.provideMerge(FileQueueStateStoreLive),
  Layer.provideMerge(SessionIdLive),
  Layer.provideMerge(ResumeOutcomeLive),
  // Same one-shared-instance rule as SessionIdLive: the adapter captures this
  // holder during its layer build and the program installs into it later. Two
  // instances would leave the adapter reading a holder nobody ever fills, and
  // every write refusing as unbound.
  Layer.provideMerge(SessionBinderLive),
)

/**
 * Production dependency bundle: the config source (read from
 * `process.env`), the network client, and the file system. These are the
 * leaves `AppLayer` reads — the ConfigProvider during its build (so
 * `ZulipAdapterLive`'s own `parseEnv` reads it), and `HttpClient` +
 * `FileSystem` from context at construction. `fromEnv()` reads
 * `process.env` lazily; since the env never mutates at runtime the
 * lazy read is equivalent to a one-time snapshot. Tests substitute a
 * fixture platform (a `ConfigProvider.fromMap` source over the same
 * `AppLayer`) — provision at the dependency boundary, never a re-built
 * composition.
 */
export const PlatformLive: Layer.Layer<
  HttpClient.HttpClient | FileSystem.FileSystem | ChildProcessSpawner.ChildProcessSpawner
> = Layer.mergeAll(
  ConfigProvider.layer(envConfigProvider()),
  FetchHttpClient.layer,
  NodeServices.layer,
)

/**
 * The fully-provided production layer: `AppLayer` fed its leaves by
 * `PlatformLive`. `provideMerge` keeps the platform services in the
 * output so `makeProgram`'s own captured `FileSystem` is satisfied by the
 * same provision that feeds the app layer's builds — one `Effect.provide`
 * at the edge, so the language-service `multipleEffectProvide` rule stays
 * green. `R = never`: the composition root has no unmet
 * requirements.
 */
export const MainLive: Layer.Layer<
  | SubstrateAdapter
  | CursorStoreTag
  | SubscriptionStoreTag
  | CallHandOverTag
  | QueueStateStoreTag
  | SessionIdTag
  | ResumeOutcomeTag
  | SessionBinderTag
  | HttpClient.HttpClient
  | FileSystem.FileSystem
  | ChildProcessSpawner.ChildProcessSpawner,
  EnvConfigError
> = Layer.provideMerge(AppLayer, PlatformLive)

/** Minimal stdin shape {@link clientDisconnect} listens on. */
interface CloseEmitter {
  once(event: string, listener: () => void): unknown
  removeListener(event: string, listener: () => void): unknown
}

/**
 * Resolves when the MCP client disconnects: its end of the stdio pipe
 * reaches EOF (`end`) or closes (`close`). A plain parent exit delivers no
 * SIGINT/SIGTERM, so this pipe-close is the server's only disconnect
 * signal. Raced against the daemon event pump in {@link main}, completing
 * here unwinds the program scope (pump-cancel → release → close) and the
 * child exits instead of orphaning and accumulating across sessions.
 */
export const clientDisconnect = (stdin: CloseEmitter): Effect.Effect<void> =>
  Effect.callback<void>((resume) => {
    let settled = false
    const onClose = () => {
      if (settled) return
      settled = true
      stdin.removeListener('end', onClose)
      stdin.removeListener('close', onClose)
      resume(Effect.void)
    }
    stdin.once('end', onClose)
    stdin.once('close', onClose)
    return Effect.sync(() => {
      stdin.removeListener('end', onClose)
      stdin.removeListener('close', onClose)
    })
  })

/**
 * Process entry point. A pure runtime edge: the boot program provided the
 * composition root, run at the single `runMain` call. Shutdown fires on
 * either of two triggers: a signal (SIGINT/SIGTERM) interrupting the
 * program fiber, or the MCP client disconnecting — {@link clientDisconnect}
 * over `process.stdin`, raced against the daemon pump inside
 * {@link makeProgram} so a plain parent exit (no signal) still tears down
 * instead of orphaning the child. Either way the
 * scope finalizers fire (pump-cancel → release → close) and the Exit maps
 * to the process exit code via runMain's default teardown.
 *
 * The stderr logger layer routes every `Effect.log*` inside the program to
 * STDERR, so nothing the program logs reaches the MCP JSON-RPC channel on
 * STDOUT.
 */
export const main = (): void =>
  NodeRuntime.runMain(
    makeProgram({
      transport: new StdioServerTransport(),
      shutdownSignal: clientDisconnect(process.stdin),
      launchCwd: process.cwd(),
    }).pipe(Effect.provide(MainLive)),
  )

if (import.meta.main) {
  main()
}
