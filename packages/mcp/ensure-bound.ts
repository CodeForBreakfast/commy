import type { AcquiredIdentity, BotName } from '@commy/core/ports'
import { Deferred, Effect, Exit, Option, Ref } from 'effect'

export interface EnsureBoundDeps<E> {
  /**
   * Bind the plugin to an identity by name. Production passes
   * `adapter.identity.acquire`; tests pass a spy. Idempotent semantics
   * are NOT assumed here — this helper is the source of de-duplication
   * via a single-flight Deferred.
   */
  readonly acquire: (name: BotName) => Effect.Effect<AcquiredIdentity, E>
  /**
   * Identity name to bind to. Resolved upstream — `server.ts` uses
   * `parsed.botName` verbatim for persistent bots, while the identity
   * cache mints the ephemeral `cc-<suffix>` name per call via
   * `composeBotName`.
   */
  readonly name: BotName
  /**
   * Post-acquire work, sequenced into the caller's call but run AFTER the
   * state machine has recorded the binding.
   *
   * The ordering is load-bearing and the reason this is a separate hook rather
   * than something `acquire` wraps. Post-acquire work RE-ENTERS the bind seam:
   * seeding a seat's subscriptions calls `inbox.subscribe`, which reaches for a
   * bound credential like any other state-holding call. Run while the state
   * still says `pending`, that re-entry awaits the very `Deferred` its own
   * caller is responsible for completing — a self-deadlock that hangs the
   * seat's first action.
   *
   * Recording the binding first is also the honest model: the identity exists
   * the moment `acquire` returns it. What follows is work done AS that
   * identity, not part of obtaining it.
   *
   * The caller still waits for this, so the "subscriptions are seeded before
   * the tool result returns" contract holds. What changes is that a CONCURRENT
   * caller is released as soon as the identity exists rather than waiting out
   * an unrelated caller's seeding.
   */
  readonly afterAcquire?: (acquired: AcquiredIdentity) => Effect.Effect<void, E>
}

/**
 * Lazy-acquire wrapper for ephemeral Claude Code sessions.
 * Production callers wrap `post`/`react`/`unreact` with
 * this so the first attribution-producing tool call triggers
 * `adapter.identity.acquire(name)` once; subsequent calls await the
 * cached result.
 *
 * On failure the state resets to idle so the next caller rebuilds it —
 * no sticky "acquire-broken" state. Concurrent first callers see the
 * same outcome (success or failure) via a shared Deferred; a *fresh*
 * call after a failure issues a brand-new acquire round-trip.
 *
 * `current()` is a passive accessor — it never triggers acquire. The
 * release-shutdown body reads it to decide whether to call
 * `identity.release()` on exit; pre-acquire ephemeral sessions skip
 * release entirely.
 *
 * `ensureBound()` returns the acquire Effect verbatim, so the typed `E`
 * channel flows through to whichever runtime edge runs it — no internal
 * `runPromise`/`Cause.squash` bridge. The factory is itself an Effect so
 * the backing state `Ref` allocates inside the program rather than at a
 * stray `Effect.runSync` seam.
 */
export interface EnsureBound<E> {
  (): Effect.Effect<AcquiredIdentity, E>
  /** AcquiredIdentity if acquire has resolved, undefined otherwise. */
  current(): AcquiredIdentity | undefined
  /**
   * The identity once any acquire in flight has finished, or none if nothing
   * is bound then. Never starts an acquire.
   */
  settled(): Effect.Effect<Option.Option<AcquiredIdentity>>
}

/**
 * Internal state machine. The three variants are mutually exclusive
 * — at any instant the helper is in exactly one. Encoding as a tagged
 * union (instead of two independent slots) makes the invariant explicit
 * to the compiler and rules out "pending AND acquired both set" as an
 * unrepresentable state. Held in a plain Ref: the idle→pending swap is a
 * single synchronous `Ref.modify`, so the first caller wins the race and
 * runs the acquire inline while concurrent callers await its Deferred —
 * no extra fiber, no semaphore.
 */
type AcquireState<E> =
  | { readonly kind: 'idle' }
  | { readonly kind: 'pending'; readonly deferred: Deferred.Deferred<AcquiredIdentity, E> }
  | { readonly kind: 'acquired'; readonly identity: AcquiredIdentity }

type AcquireDecision<E> =
  | { readonly kind: 'have'; readonly identity: AcquiredIdentity }
  | { readonly kind: 'await'; readonly deferred: Deferred.Deferred<AcquiredIdentity, E> }
  | { readonly kind: 'run'; readonly deferred: Deferred.Deferred<AcquiredIdentity, E> }

export const createEnsureBound = <E>(deps: EnsureBoundDeps<E>): Effect.Effect<EnsureBound<E>> =>
  Effect.map(Ref.make<AcquireState<E>>({ kind: 'idle' }), (stateRef): EnsureBound<E> => {
    const acquire: Effect.Effect<AcquiredIdentity, E> = Effect.gen(function* () {
      // A fresh Deferred per call; only the idle winner installs and uses
      // its own, the rest discard theirs and await the pending one.
      const fresh = yield* Deferred.make<AcquiredIdentity, E>()
      const decision = yield* Ref.modify(
        stateRef,
        (state): readonly [AcquireDecision<E>, AcquireState<E>] => {
          if (state.kind === 'acquired') {
            return [{ kind: 'have', identity: state.identity }, state]
          }
          if (state.kind === 'pending') {
            return [{ kind: 'await', deferred: state.deferred }, state]
          }
          return [
            { kind: 'run', deferred: fresh },
            { kind: 'pending', deferred: fresh },
          ]
        },
      )
      if (decision.kind === 'have') return decision.identity
      if (decision.kind === 'await') return yield* Deferred.await(decision.deferred)
      return yield* deps.acquire(deps.name).pipe(
        Effect.onExit((exit) =>
          Ref.set(
            stateRef,
            Exit.match(exit, {
              onFailure: () => ({ kind: 'idle' as const }),
              onSuccess: (identity) => ({ kind: 'acquired' as const, identity }),
            }),
          ).pipe(Effect.zipRight(Deferred.done(decision.deferred, exit))),
        ),
        // Outside the `onExit` above, so the state already reads `acquired`
        // and this hook's own re-entry into the seam resolves instead of
        // awaiting itself. The documented failure contract is preserved by
        // hand: a hook that fails still drops the state back to idle, so the
        // next caller re-acquires and re-runs it.
        Effect.tap((acquired) =>
          deps.afterAcquire === undefined
            ? Effect.void
            : // `onError`, not `tapError`: a hook that THROWS dies rather than
              // failing, and a defect must drop the binding for the same reason
              // a typed failure does — the post-acquire work did not complete.
              deps
                .afterAcquire(acquired)
                .pipe(Effect.onError(() => Ref.set(stateRef, { kind: 'idle' as const }))),
        ),
      )
    })

    const ensureBound = (): Effect.Effect<AcquiredIdentity, E> => acquire
    ensureBound.current = (): AcquiredIdentity | undefined => {
      const state = Effect.runSync(Ref.get(stateRef))
      return state.kind === 'acquired' ? state.identity : undefined
    }
    ensureBound.settled = (): Effect.Effect<Option.Option<AcquiredIdentity>> =>
      Effect.flatMap(Ref.get(stateRef), (state) => {
        if (state.kind === 'acquired') return Effect.succeedSome(state.identity)
        if (state.kind === 'pending') {
          return Effect.map(
            Effect.exit(Deferred.await(state.deferred)),
            Exit.match({ onFailure: () => Option.none(), onSuccess: Option.some }),
          )
        }
        return Effect.succeedNone
      })
    return ensureBound
  })
