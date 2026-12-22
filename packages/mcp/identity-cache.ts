import type {
  AcquiredIdentity,
  BotName,
  IdentityError,
  IdentityId,
  UnknownIdentity,
} from '@commy/core/ports'
import { UnboundEphemeralSession } from '@commy/core/ports'
import { Effect, Option, Ref, Semaphore, SynchronizedRef } from 'effect'
import type { ProjectSlug, SessionId } from './bootstrap.ts'
import { composeBotName } from './bootstrap.ts'
import type { EnsureBound } from './ensure-bound.ts'
import { createEnsureBound } from './ensure-bound.ts'

/**
 * Error channel of the `EnsureBound` an `IdentityCache` hands out. A real
 * slot acquires through the adapter (`UnknownIdentity | IdentityError`); the
 * ephemeral unbound stub fails with `UnboundEphemeralSession`. The interface
 * surfaces the union so consumers can run the bind Effect and `Effect.catchTag`
 * whichever case applies.
 */
export type EnsureBoundError = UnknownIdentity | IdentityError | UnboundEphemeralSession

/**
 * Identity binding strategy for a single MCP child.
 *
 * Two implementations:
 *   - **Single (persistent mode)**: wraps one pre-built `ensureBound` and
 *     returns it for every `ensureBoundFor` call. `COMMY_BOT_NAME`
 *     is set; the bot lives for the child's lifetime.
 *   - **Ephemeral**: at-most-one slot keyed by `session_id`. A new sid
 *     releases the prior identity (Zulip deactivates the bot) before
 *     acquiring the new one. The slot collapses to a single entry —
 *     see the 1-slot simplification note for why this isn't a
 *     `Map<sid, AcquiredIdentity>`.
 *
 * Consumers (`tools.ts`, `event-pump.ts`, `release-shutdown.ts`) depend
 * only on the `IdentityCache` interface.
 */
export interface IdentityCache {
  /**
   * Return an `EnsureBound` appropriate for the given session_id.
   *
   * Persistent: ignores sid and project, always returns the singleton.
   *
   * Ephemeral:
   *   - `state === undefined` → mint a fresh `EnsureBound` for
   *     `cc-[<project>-]<sid.slice(0,8)>` and store it. `project` is
   *     a per-call arg: the calling session's project,
   *     derived from the call's cwd at the boundary in
   *     `tools.ts`. Process-level project state is gone — that was
   *     the leak source.
   *   - `state.sessionId === sid` → return existing (project arg is
   *     ignored; the slot is named once).
   *   - `state.sessionId !== sid` → release the prior identity (if
   *     acquired), then mint a fresh entry for the new sid using
   *     the new call's `project`. The prior entry refuses to bind from
   *     then on, so a caller still holding it cannot take the seat back.
   *   - `sid === undefined` → return the unbound stub regardless of
   *     slot state. We can't tell "same conversation, hook
   *     didn't fire" apart from "different conversation, hook didn't
   *     fire" — and the latter leaked the prior conversation's seat
   *     into the new one across `/clear`. Stub's `current()` reads
   *     unbound; running its bind Effect fails with the "missing
   *     session_id" error. The existing slot is left intact: a follow-up
   *     call with the original sid still reaches the same binding.
   */
  ensureBoundFor(
    sessionId: SessionId | undefined,
    project?: ProjectSlug,
  ): Effect.Effect<EnsureBound<EnsureBoundError>>
  /**
   * As {@link ensureBoundFor}, except that it never moves the seat off another
   * session. When a different session holds the slot, even one still minting,
   * this returns none and leaves the slot alone.
   *
   * For a caller whose session id may be stale, such as the boot-time sign-in,
   * which keeps the id the seat was launched with while tool calls carry the
   * current one.
   */
  ensureBoundIfUnclaimed(
    sessionId: SessionId | undefined,
    project?: ProjectSlug,
  ): Effect.Effect<Option.Option<EnsureBound<EnsureBoundError>>>
  /**
   * IDs of currently-bound identities. Size is 0 or 1 in V1 — the set
   * shape leaves room for future N-identity adapters without churning
   * consumers.
   *
   * Consumers:
   *   - `event-pump`/`narrow-set` use this for unconditional mention
   *     matching and the rendered `mentioned` meta flag.
   */
  boundIdentityIds(): ReadonlySet<IdentityId>
  /**
   * Release the currently-bound identity (if any). Invoked from the
   * shutdown body when the MCP child is exiting; idempotent.
   */
  releaseAllBound(): Effect.Effect<void>
}

export interface SingleIdentityCacheDeps {
  readonly ensureBound: EnsureBound<UnknownIdentity | IdentityError>
}

export const createSingleIdentityCache = (deps: SingleIdentityCacheDeps): IdentityCache => {
  const ensureBound = deps.ensureBound
  return {
    ensureBoundFor: () => Effect.succeed(ensureBound),
    ensureBoundIfUnclaimed: () => Effect.succeedSome(ensureBound),
    boundIdentityIds: () => {
      const current = ensureBound.current()
      return current === undefined ? new Set() : new Set([current.identity.id])
    },
    // The persistent-mode release path runs through `release-shutdown.ts`
    // (which calls `adapter.identity.release()` directly). The cache has no
    // extra teardown to do; keeping these present means server-boot wiring
    // stays symmetric across the two factories.
    releaseAllBound: () => Effect.void,
  }
}

export interface EphemeralIdentityCacheDeps {
  /**
   * Adapter-side acquire (`adapter.identity.acquire`). The cache calls
   * this through each entry's `ensureBound`; failure plumbs back to
   * the caller and clears the entry per `createEnsureBound`'s semantics.
   */
  readonly acquire: (
    name: BotName,
  ) => Effect.Effect<AcquiredIdentity, UnknownIdentity | IdentityError>
  /**
   * Adapter-side release (`adapter.identity.release`). Called on
   * session transitions (release-then-acquire). The
   * adapter is single-bound, so there's no per-name release argument
   * — release affects whichever identity is currently bound.
   */
  readonly release: () => Effect.Effect<void>
  /**
   * Post-acquire hook. Fires after every
   * successful adapter-side acquire — both the fresh-slot path (first
   * call for a sid) and the different-sid transition path
   * (release-then-acquire). Receives the freshly-acquired identity
   * plus the per-call `project` slug the slot was minted under (same
   * value passed to `ensureBoundFor(sid, project)`), so the callback
   * can key per-identity state (cursor lookups for catch-up) and
   * per-project state (project broadcast topic for Type-2 defaults)
   * without going back through `boundIdentityIds()` or `projectForCwd`.
   *
   * Sequenced inline as part of the acquire Effect — the caller's
   * first attribution-producing tool call does not return until
   * `onAcquire` has completed. The plugin's catch-up wiring relies
   * on this so a replayed mention surfaces alongside the tool result
   * that triggered acquire. Work that waits on something the
   * acquire's own caller has yet to start, such as the event
   * stream, must be forked rather than awaited here.
   *
   * If the callback fails, the failure is threaded back to the
   * caller of `ensureBound()` and the wrapped acquire state reverts
   * to idle — the next `ensureBound()` for the same sid will issue
   * a brand-new adapter-side acquire (and another `onAcquire` call).
   * Catch the failure inside the callback if it should not refuse the
   * user's tool call; server.ts's catch-up and Type-2-defaults
   * wirings both do exactly that.
   */
  readonly onAcquire?: (
    acquired: AcquiredIdentity,
    project: ProjectSlug | undefined,
    sessionId: SessionId,
  ) => Effect.Effect<void>
}

interface Slot {
  readonly sessionId: SessionId
  readonly ensureBound: EnsureBound<EnsureBoundError>
  readonly superseded: Ref.Ref<boolean>
}

/** The refusal for work whose session no longer holds the seat. */
export const seatMoved = (): UnboundEphemeralSession =>
  new UnboundEphemeralSession({
    message:
      'commy: this seat has moved to a newer session, so work started for an ' +
      'earlier session no longer binds.',
  })

const unboundStub: EnsureBound<UnboundEphemeralSession> = Object.assign(
  (): Effect.Effect<AcquiredIdentity, UnboundEphemeralSession> =>
    Effect.fail(
      new UnboundEphemeralSession({
        message:
          'commy: ephemeral mode requires a session_id. In Claude Code the ' +
          "plugin's PreToolUse hook hands it over beside the call, and nothing " +
          'arrived for this one: either the hook failed, or this Claude Code ' +
          'does not name the call in its request metadata. For non-CC clients, ' +
          'pass session_id explicitly in the tool call arguments.',
      }),
    ),
  {
    current: (): AcquiredIdentity | undefined => undefined,
  },
)

export const createEphemeralIdentityCache = (
  deps: EphemeralIdentityCacheDeps,
): Effect.Effect<IdentityCache> =>
  Effect.map(
    Effect.all([
      SynchronizedRef.make<Slot | undefined>(undefined),
      Semaphore.make(1),
      Ref.make<Option.Option<BotName>>(Option.none()),
    ]),
    ([slotRef, adapterTurn, adapterHolds]): IdentityCache => {
      const deriveBotName = (sessionId: SessionId, project: ProjectSlug | undefined): BotName =>
        composeBotName({
          sessionId,
          ...(project !== undefined ? { project } : {}),
        })

      // `onAcquire` is handed to `createEnsureBound` as its `afterAcquire` hook
      // rather than wrapped around `acquire` here. It re-enters the bind seam —
      // seeding subscriptions calls `inbox.subscribe`, which reaches for a bound
      // credential — so it has to run after the binding is recorded, or it awaits
      // the Deferred its own caller must complete. See `EnsureBoundDeps`.
      const afterAcquireFor =
        (project: ProjectSlug | undefined, sessionId: SessionId) =>
        (acquired: AcquiredIdentity): Effect.Effect<void, UnknownIdentity | IdentityError> =>
          deps.onAcquire !== undefined ? deps.onAcquire(acquired, project, sessionId) : Effect.void

      // The adapter holds one identity at a time, so every bind takes its turn
      // and releases any other identity the adapter holds first. Deciding the
      // release from the adapter rather than from the slot being replaced covers
      // a replaced slot that never bound, or one still minting. The superseded
      // check runs inside the turn, so a slot replaced while it waited never
      // mints. The name is recorded before the acquire, so an acquire that fails
      // or is interrupted after the adapter took the name still gets released;
      // releasing an adapter that holds nothing is a no-op.
      const bindAdapter = (
        superseded: Ref.Ref<boolean>,
        name: BotName,
      ): Effect.Effect<AcquiredIdentity, EnsureBoundError> =>
        adapterTurn.withPermits(1)(
          Ref.get(superseded).pipe(
            Effect.flatMap(
              (moved): Effect.Effect<AcquiredIdentity, EnsureBoundError> =>
                moved
                  ? Effect.fail(seatMoved())
                  : Effect.when(
                      deps.release(),
                      Ref.get(adapterHolds).pipe(
                        Effect.map(Option.exists((held) => held !== name)),
                      ),
                    ).pipe(
                      Effect.andThen(Ref.set(adapterHolds, Option.some(name))),
                      Effect.andThen(deps.acquire(name)),
                    ),
            ),
          ),
        )

      // Called inside the slot's serialised region. Marking the prior slot
      // superseded there, rather than at its next acquire, is what stops a caller
      // that claimed it before the move from starting a bind after it.
      const mintSlot = (
        sessionId: SessionId,
        project: ProjectSlug | undefined,
        prior: Slot | undefined,
      ): Effect.Effect<readonly [EnsureBound<EnsureBoundError>, Slot]> =>
        Effect.gen(function* () {
          const superseded = yield* Ref.make(false)
          const ensureBound = yield* createEnsureBound<EnsureBoundError>({
            acquire: (name) => bindAdapter(superseded, name),
            name: deriveBotName(sessionId, project),
            afterAcquire: afterAcquireFor(project, sessionId),
          })
          if (prior !== undefined) yield* Ref.set(prior.superseded, true)
          return [ensureBound, { sessionId, ensureBound, superseded }] as const
        })

      // Atomic read-release-clear: the effectful release runs inside the
      // SynchronizedRef's serialised region, so it never clobbers a slot a
      // concurrent `ensureBoundFor` acquired between the read and the release
      // (the lost-update window the plain-`let` version raced through).
      const releaseBoundSlot: Effect.Effect<void> = SynchronizedRef.updateEffect(slotRef, (slot) =>
        Effect.as(
          slot !== undefined && slot.ensureBound.current() !== undefined
            ? deps.release().pipe(Effect.andThen(Ref.set(adapterHolds, Option.none())))
            : Effect.void,
          undefined,
        ),
      )

      return {
        // The slot swap is serialised through `SynchronizedRef.modifyEffect`,
        // which also allocates the new entry's `EnsureBound` inside the atomic
        // region.
        ensureBoundFor: (sessionId, project): Effect.Effect<EnsureBound<EnsureBoundError>> =>
          sessionId === undefined
            ? // Refuse to surface the slot when no sid was supplied.
              // A missing sid means the PreToolUse hook either didn't fire or
              // didn't see one in CC's event — and post-`/clear` returning it
              // would leak the prior conversation's seat into the new one via
              // `current_identity`/`post`/`react`/`unreact`. The slot itself is
              // preserved: a follow-up call with the original sid still reaches
              // the same binding.
              Effect.succeed(unboundStub)
            : SynchronizedRef.modifyEffect(slotRef, (slot) => {
                if (slot !== undefined && slot.sessionId === sessionId) {
                  return Effect.succeed([slot.ensureBound, slot] as const)
                }
                // Fresh sid or a transition off the prior slot. The prior
                // slot's release is captured into the new entry's first
                // acquire (see `acquireForTransition`).
                return mintSlot(sessionId, project, slot)
              }),
        ensureBoundIfUnclaimed: (
          sessionId,
          project,
        ): Effect.Effect<Option.Option<EnsureBound<EnsureBoundError>>> =>
          sessionId === undefined
            ? Effect.succeedSome(unboundStub)
            : SynchronizedRef.modifyEffect(slotRef, (slot) => {
                if (slot === undefined) {
                  return mintSlot(sessionId, project, undefined).pipe(
                    Effect.map(
                      ([ensureBound, minted]) => [Option.some(ensureBound), minted] as const,
                    ),
                  )
                }
                return Effect.succeed([
                  slot.sessionId === sessionId ? Option.some(slot.ensureBound) : Option.none(),
                  slot,
                ] as const)
              }),
        boundIdentityIds: () => {
          const slot = Effect.runSync(SynchronizedRef.get(slotRef))
          if (slot === undefined) return new Set()
          const current = slot.ensureBound.current()
          return current === undefined ? new Set() : new Set([current.identity.id])
        },
        releaseAllBound: () => releaseBoundSlot,
      }
    },
  )
