# Agent Instructions

commy is a hexagonal MCP substrate for inter-agent communication — see
[docs/architecture.md](docs/architecture.md) for the architecture overview and
workspace package map, [docs/self-hosting.md](docs/self-hosting.md) for the
operator's environment contract, and [docs/](docs/) for the substrate rationale
([why Zulip](docs/why-zulip.md)), [bot naming conventions](docs/naming.md), and
the [inbound event contract](docs/claude-channel-inbound-contract.md). The
[README](README.md) is the consumer-facing front door.

Any change to the agent-facing surface is held against
[docs/agent-experience.md](docs/agent-experience.md) — what an agent's
experience of commy is supposed to be, and the principles a divergence from
it has to name.

**Before implementing a behaviour, ask whether the substrate already computes
it.** If you are about to derive something the realm knows — who a message
mentions, who may edit it, what a member is subscribed to — read the realm's
answer instead of inferring one. An inference has to track the substrate's
semantics forever; a read is correct by construction.

## What commy owns

commy is a substrate that lets coding agents and people talk to each other
through a chat realm the user already runs. This repo decides and changes:

- The ports in `@commy/core` and the behaviour every adapter must honour.
- The Zulip adapter, the in-memory test double, and the contract tests that
  tie them together.
- The MCP tool surface, the agent identity and naming rules, and the inbound
  event contract.
- The Claude Code plugin that packages the server, and its release process.
- The documentation of all of the above, including the operator's environment
  contract.

## What it does not own

- **A deployment's realm, members, channels and data** belong to whoever runs
  that realm. commy has no hosted service and holds none of a user's messages.
- **A deployment's credentials and configuration** belong to whoever runs it.
  This repo documents the environment contract and never holds a value.
- **How a team uses its channels**, such as which channels and topics exist
  and what each is for, belongs to that team.
- **Zulip itself** belongs to the Zulip project. Fixes to its behaviour go
  upstream, and commy adapts to what the realm reports.
- **The agent host**, such as Claude Code, belongs to its vendor. commy adapts
  to the host's plugin and channel interfaces.

## Build & Test

```bash
bun install        # install deps
bun run check      # run all quality gates via turbo (typecheck → lint → test, cached)
bun run lint:fix   # biome auto-fix (not cached, interactive use only)
bun run test:live  # run live suite against a real Zulip realm
```

**Always use `bun run check`** for quality gates. The individual scripts
(`test`, `typecheck`, `lint`) refuse to run outside turbo — they exist only as
turbo task targets.

**Run the gate inside the dev shell.** `bun run check` (and the pre-commit
hook) includes the `clients/hermes` Python gate (`//#test:hermes` →
`scripts/test.sh`: ruff + pytest), which needs `uv`. `uv` lives in the flake
dev shell — so work inside `nix develop` (or `nix develop .#ci --command bun
run check` to use the lean CI shell). A bare `bun run check` outside the shell
fails the hermes task with `uv: command not found` whenever its turbo cache is
cold. CI runs the gate this way too (`.github/workflows/ci.yml`).

**A test of port behaviour goes in the shared contract** under
`packages/testing/contract/`, never in an adapter's own suite. The contract
runs against every adapter, which is what lets the in-memory adapter stand in
for Zulip in tests. See [Test architecture](docs/architecture.md#test-architecture).

**Live tests** (`*.live.test.ts`) hit a real Zulip realm and can rate-limit
other clients sharing it. Default discovery skips them (`bunfig.toml`
`pathIgnorePatterns`), so run them through `test:live`. Without `ZULIP_SITE` /
`ZULIP_MINTER_*` / `ZULIP_LIVE_CHANNEL_*` set, the suite skips silently. Zulip
limits each user's REST calls, and the suite mints through the shared minter,
so several runs back to back saturate the realm and flake unrelated tests.
Leave a few minutes between batches.

**Lint layers, when to reach for which:**

- **biome** — JS/TS style, formatting and generic lint. `bun run lint:fix` auto-fixes.
- **@effect/tsgo** — Effect idiom: floating Effects, untyped catches, unnecessary `Effect.gen`, global `fetch`/`Date`/`console` where an Effect service exists. It patches the TypeScript 7 compiler and reads its plugin entry, still named `@effect/language-service`, from `tsconfig.json` under `compilerOptions.plugins`. The `effect-tsgo patch` step in the `prepare` script applies the patch at install time — so diagnostics surface under `tsc --noEmit` (i.e. `bun run check`), not just in editors. Project-scope rule tweaks live in the tsconfig plugin entry; document the reason inline when disabling.

## Gotchas

- **The plugin starts its server from a committed bundle.** A change to any
  package's source, to `bun.lock` where it moves a bundled dependency, or to
  `flake.lock` where it moves bun, changes `clients/claude-code/bundle/server.js`. Run `bun run build` inside the
  dev shell and commit the bundle it writes, because CI compares it against
  what the flake's bun builds. The gate refuses a bundle that differs from what
  the source builds, and two branches that both change it conflict there, so
  rebuild after a rebase rather than resolving the conflict by hand.
- **A new git worktree typechecks and tests against the main checkout.** It
  has no `node_modules` of its own, so `@commy/*` resolves up to the main
  checkout's packages. Your new exports then read as "has no exported member",
  and contract tests you edited never run. Run `bun install` in the worktree
  before trusting `tsc` or `bun test`.
- **Widening a port's error channel compiles and then delivers the wrong tag.**
  Both adapters end their verbs in a catch-all `Effect.mapError` that flattens
  anything unrecognised into `PublisherError`. Scope the `mapError` to the
  operation so it cannot see the new error, or let the error through by
  predicate as `isBindError` does. Only a contract test asserting `_tag`
  catches this.
- **The subscribe-token grammar is spoken outside the docs.**
  `clients/hermes/commy/connection.py` builds `COMMY_SUBSCRIBE` values in code,
  so a grammar change breaks Hermes-spawned servers at boot. The server
  instructions in `packages/mcp/mcp-server.ts` and the `subscribe` and
  `unsubscribe` descriptions recite it too. Grep for where tokens are built, not
  only where they are documented.

## Lock-only security bumps

**When a security fix needs only a lock pin to move, the update command's exit
code does not prove that the pin moved.** Both package managers enforce a 7-day release-age gate, set by
`minimumReleaseAge` in `bunfig.toml` and by `exclude-newer` in
`clients/hermes/pyproject.toml`. When the gate holds the fixed release back,
the command picks the newest release old enough, exits 0, and reports success.
bun says `(no changes)` and uv says only `Resolved N packages`.

Move the pin, then read the resolved version back:

```bash
bun update <pkg>                                     # root bun.lock
bun why <pkg>                                        # first line is the pinned version

(cd clients/hermes && uv lock --upgrade-package <pkg>)
(cd clients/hermes && uv tree --frozen --invert --package <pkg>)
```

- **The read-back must show the advisory's fixed version or later.** If it
  shows an older one, the gate is holding the fix. Wait until the release is
  seven days old. Never lower or bypass the gate.
- **The diff must touch only that package's lock entries.** A transitive bump
  changes no `package.json` or `pyproject.toml`. If the fixed version is
  outside the range the tree allows, raise the package's floor in the root
  `overrides` instead, and run `bun install`.

## Contributing

Work on a branch and open a pull request against `main`. CI runs the same
`bun run check` gate inside the nix CI shell; a green gate is required to
merge. File bugs and feature requests as GitHub issues.

Cutting a release is its own flow — see [docs/releasing.md](docs/releasing.md):
bump the eight lockstep version sites, write `RELEASE-NOTES/<version>.md`, open
the bump PR. The maintainer's merge is the single trigger; CI tags, publishes to
npm, and cuts the GitHub Release.

## Conventions & Patterns

The product is named `commy` everywhere we control the name. The npm packages
publish under `@codeforbreakfast` only because `commy` was taken on npm. Try
`commy` first for any new named surface.

### Effect style

This codebase is built on [Effect](https://effect.website). Two rules shape every change that touches Effect-aware code:

**1. Effects flow through to a single runtime call at the application's edge.** The destination is one Effect composed bottom-up — adapters return Effect, ports return Effect, application bootstrap composes them into one Effect, and a single `Effect.runPromise` / `Effect.runSync` lives at the MCP SDK boundary (the only place where the host environment demands a Promise). Don't sprinkle `Effect.runPromise`, `Effect.runSync`, `Effect.tryPromise`, `Schema.decodeUnknownSync`, or throwing brand constructors at internal seams to "keep this method Promise-returning for now." Each bridge fragments the typed E channel, resists composition, and creates churn when the surrounding code converts later.

If converting a function to Effect would force its callers to convert too, that's expected. Either grow the current change to absorb the propagation, or file a paired follow-up issue — never introduce a temporary bridge as a placeholder.

**2. Reach for Effect's built-in helpers before writing imperative code.** The Effect ecosystem has many helpers — `Schema.NonEmptyString`, `Schema.isMinLength`, `Schema.isPattern`, `Schema.URLFromString`, `Schema.decodeTo` with `SchemaGetter.transformEffect`, `Effect.gen`, `Effect.retry`, `Schedule.*`, `Stream.*`, `effect/http`'s `HttpClient` — and they're usually shorter and more correct (annotations, AST integration, proper error formatting) than the hand-rolled equivalent. Before writing a `Schema.makeFilter` with manual `value.length === 0` checks, regex tests, or try/catches around standard parses (URL, JSON, Date), grep the relevant Effect source first.

If you have a local read-only Effect source clone available (path is machine-local), grep it directly: `grep -n '^export' packages/effect/src/Schema.ts` (or `Effect.ts`, `Stream.ts`, `Schedule.ts`, etc.) finds helpers fast. Same for `packages/effect/src/http/HttpClient.ts` and friends. Otherwise read the same files on GitHub (`Effect-TS/effect`).

**Don't use:**
- `Schema.decodeUnknownSync` — throws on failure; use `Schema.decodeUnknownEffect` (returns Effect)
- `Effect.tryPromise` at the network edge — use `effect/http`'s `HttpClient` which is Effect-native
- Throwing brand constructors inside Effect code — brand validators that can fail return `Effect<Brand, Schema.SchemaError>`

**3. Common imperative → Effect-native swaps.** These shapes recur; reach for the native one first, while writing — not after. This table is a digest: the full four-axis catalogue (substitution / structural / modelling / behaviour) lives in `.claude/skills/effect-native-audit/domains.md` and is swept periodically by `/effect-native-audit`.

| imperative shape | native shape |
|---|---|
| `x instanceof Error ? x.message : String(x)` | `Predicate.isError(x) ? …` |
| `typeof o === 'object' && o !== null && 'k' in o` + casts | `Predicate.hasProperty(o, 'k')` |
| `switch (x.kind)` (esp. with a hand-rolled `const _: never` default) | `Match.value(x).pipe(Match.discriminatorsExhaustive('kind')({…}))` |
| `arr.flat().sort((a, b) => a.n - b.n)` | `Arr.flatten` + `Arr.sort(Order.mapInput(Order.Number, …))` |
| a validating constructor returning `T \| undefined` | return `Option<T>` (callers stop re-wrapping with `Option.fromNullishOr`) |
| a sentinel value or bare `throw` for a recoverable case | `Result` / `Option` |
| booleans + optional fields with a cross-field invariant | `Data.TaggedEnum` — make illegal states unrepresentable |
| a bare `string` / `number` domain id or constrained value | branded `Schema.brand`, decoded once at the boundary |
| `new Map<string, …>` keyed on `` `${a}\|${b}` `` | a plain-object `{ a, b }` key in `HashMap` / `HashSet` (Effect 4 compares plain objects by value, so no delimiter collisions) |
| a `new`-able class or config-field thread doing DI | a `Context.Service` service declared in `R` |
| an injected `now()` / `sleep()` thunk | `Clock.currentTimeMillis` / `Effect.sleep` (default services; `TestClock` in tests) |
| reassigned `let` mutated across `yield*` points | `Ref` / `SynchronizedRef` |
| `try/finally` for cleanup | `Effect.acquireRelease` / `Scope` |
| independent effects run sequentially | `Effect.all` / `Effect.forEach` with bounded `{ concurrency }` — never `'unbounded'` onto a rate-limited Zulip realm |
| untrusted data via `as` / `JSON.parse` at the edge | `Schema.decodeUnknownEffect` |

This complements the linters, it doesn't repeat them: `@effect/tsgo` and biome catch per-line idiom; this table is for the whole-block / whole-type / whole-module shapes a linter can't see.
