import { expect, test } from 'bun:test'
import { EventEmitter } from 'node:events'
import { tmpdir } from 'node:os'
import { captureLogger } from '@commy/core/logging'
import type {
  AcquiredIdentity,
  Directory,
  HistoryReader,
  Identity,
  IdentityId as IdentityIdType,
  IdentityOrigin,
  IdentityPort,
  InboundEvent,
  MessageInbox,
  MessagePublisher,
  Presence,
  Range,
  SubscriptionTarget,
  Timestamp as TimestampType,
} from '@commy/core/ports'
import {
  type ChannelName,
  ChannelPermalinkSchema,
  decodeChannelIdSync,
  decodeChannelNameSync,
  decodeDisplayNameSync,
  decodeIdentityIdSync,
  decodeMessageBodySync,
  decodeMessageIdSync,
  decodeThreadNameSync,
  decodeTimestampSync,
  IdentityError,
  InboxError,
  MessagePermalinkSchema,
} from '@commy/core/ports'
import { memoryAdapter } from '@commy/memory/adapter'
import { InMemoryTransport } from '@modelcontextprotocol/sdk/inMemory.js'
import { Cause, Deferred, Duration, Effect, Exit, Fiber, Layer, Option, Ref, Stream } from 'effect'
import { TestClock } from 'effect/testing'
import {
  EnvConfigError,
  InRepo,
  NotInRepo,
  parseEnv,
  parseSessionId,
  substrateAdapterLayer,
} from './bootstrap.ts'
import type { CursorStore } from './cursor-store.ts'
import { CursorStoreTag } from './cursor-store.ts'
// Above-port unit tests drive the substrate through hand-rolled port fakes and
// the in-memory adapter only — never the real Zulip adapter (see
// docs/architecture.md § Test architecture). `completeAsSubstrate` is the single
// seam that completes either to the Zulip-shaped `SubstrateAdapter` port, and it
// re-exports the `ZulipAdapter` type so this file names no `@commy/zulip` module
// directly.
import { completeAsSubstrate, type ZulipAdapter } from './memory-substrate.ts'
import { type QueueStateStore, QueueStateStoreTag } from './queue-state-store.ts'
import { ResumeOutcomeLive } from './resume-outcome.ts'
import { clientDisconnect, makeProgram, type ProgramParams } from './server.ts'
import type { BindOnDemand } from './session-binder.ts'
import {
  bindThrough,
  SessionBinderLive,
  SessionBinder as SessionBinderTag,
} from './session-binder.ts'
import { withSessionContext } from './session-context.ts'
import { SessionIdLive } from './session-id.ts'
import type { SubscribeIntent } from './subscribe-parser.ts'
import type { SubscriptionStore } from './subscription-store.ts'
import { SubscriptionStoreTag } from './subscription-store.ts'
import {
  createInMemoryQueueStateStore,
  noCallHandOverLayer,
  testPlatformLayer,
} from './test-platform.ts'

/**
 * In-memory cursor store for the boot tests — keeps the runner's homedir
 * untouched (the file-backed store writes to `<XDG_STATE_HOME>`).
 */
const inMemoryCursorStore = (): CursorStore => {
  const store = new Map<string, TimestampType>()
  return {
    read: (id: IdentityIdType) => Effect.sync(() => Option.fromNullishOr(store.get(id as string))),
    write: (id: IdentityIdType, ts: TimestampType) =>
      Effect.sync(() => {
        const prior = store.get(id as string)
        if (prior !== undefined && prior >= ts) return
        store.set(id as string, ts)
      }),
  }
}

/**
 * In-memory subscription store for the boot tests — keeps the runner's
 * homedir untouched, the same reason the cursor store is faked here.
 */
const inMemorySubscriptionStore = (): SubscriptionStore => {
  // Session-bound, id-blind: the boot tests never drive a tool call, so this
  // single-slot holder is never read/written — it exists only to satisfy the
  // store Tag without touching the runner's homedir.
  const slot: { value: Option.Option<ReadonlyArray<SubscribeIntent>> } = { value: Option.none() }
  return {
    read: () => Effect.sync(() => slot.value),
    write: (intents: ReadonlyArray<SubscribeIntent>) =>
      Effect.sync(() => {
        slot.value = Option.some(intents)
      }),
  }
}

/**
 * Build the boot program with a substituted adapter. The
 * adapter layer is parse-gated like the production `ZulipAdapterLive`, so
 * an invalid env fails the layer build — the adapter is never acquired
 * and `close()` never fires — mirroring production exactly. The logger is
 * provided both at the program edge and to `onAcquire` (cache edge).
 */
const provideProgram = (
  env: Record<string, string | undefined>,
  adapter: ZulipAdapter,
  params: ProgramParams = {},
  // The holder the program installs its bind strategy into. Tests whose
  // adapter actually needs to bind pass the same ref they built it around;
  // the rest get a fresh one nobody reads.
  binderRef?: Ref.Ref<Option.Option<BindOnDemand>>,
  queueStateStore: QueueStateStore = createInMemoryQueueStateStore(),
) => {
  // Default to a discarding capture, not the stderr logger: boot emits real
  // diagnostics (the applied subscribe set among them) and a test run's output
  // has to stay pristine, so a test that cares about a log line passes its own
  // `captureLogger` and asserts on it.
  const loggerLayer = params.loggerLayer ?? captureLogger([])
  return makeProgram({ ...params, loggerLayer }).pipe(
    Effect.provide(
      Layer.provideMerge(
        Layer.mergeAll(
          substrateAdapterLayer(parseEnv.pipe(Effect.as(adapter))),
          Layer.succeed(CursorStoreTag, inMemoryCursorStore()),
          Layer.succeed(SubscriptionStoreTag, inMemorySubscriptionStore()),
          SessionIdLive,
          binderRef === undefined ? SessionBinderLive : Layer.succeed(SessionBinderTag, binderRef),
          ResumeOutcomeLive,
          Layer.succeed(QueueStateStoreTag, queueStateStore),
          noCallHandOverLayer,
          loggerLayer,
        ),
        testPlatformLayer(env),
      ),
    ),
  )
}

const runProgram = (...args: Parameters<typeof provideProgram>) =>
  Effect.runPromiseExit(provideProgram(...args))

/** Squash a failure Exit to its underlying error for instanceof / message assertions. */
const failureValue = (exit: Exit.Exit<void, unknown>): unknown =>
  Exit.isFailure(exit) ? Cause.squash(exit.cause) : undefined

const validEnv = {
  ZULIP_SITE: 'https://zulip.example.com',
  ZULIP_MINTER_EMAIL: 'minter-bot@zulip.example.com',
  ZULIP_MINTER_API_KEY: 'kkkkkkkkkkkkkkkkkkkkkkkkkkkkkkk1',
  COMMY_BOT_NAME: 'myproject-concierge',
} as const

/** Ephemeral (lazy) mode: no COMMY_BOT_NAME, so the bot name comes off the session id. */
const lazyEnv = {
  ZULIP_SITE: 'https://zulip.example.com',
  ZULIP_MINTER_EMAIL: 'minter-bot@zulip.example.com',
  ZULIP_MINTER_API_KEY: 'kkkkkkkkkkkkkkkkkkkkkkkkkkkkkkk1',
  CLAUDE_CODE_SESSION_ID: 'abcdef12-3456-4789-89ab-cdef01234567',
} as const

interface FakeAdapterCalls {
  readonly acquired: string[]
  readonly closes: { count: number }
  readonly subscribed: SubscriptionTarget[]
  readonly events: string[]
}

const buildFakeAdapter = (
  options: {
    readonly acquireError?: unknown
    /** Typed failures returned by successive acquires, in order, before one succeeds. */
    readonly acquireFailures?: ReadonlyArray<IdentityError>
    /** What the substrate says about the bind: a fresh mint, or a bot that was already there. */
    readonly identityOrigin?: IdentityOrigin
    /** Reject every substrate-side subscribe, for the part-way-failure paths. */
    readonly subscribeError?: InboxError
    /** How the realm answers the editing-setting probe. */
    readonly editingAvailable?: MessagePublisher['editingAvailable']
  } = {},
): { readonly adapter: ZulipAdapter; readonly calls: FakeAdapterCalls } => {
  const acquired: string[] = []
  const closes = { count: 0 }
  const subscribed: SubscriptionTarget[] = []
  const events: string[] = []
  const pendingFailures = [...(options.acquireFailures ?? [])]
  const identity: Identity = {
    id: decodeIdentityIdSync('bot:myproject-concierge'),
    name: decodeDisplayNameSync('myproject-concierge'),
    kind: 'agent',
  }
  const acquiredIdentity: AcquiredIdentity = {
    credentials: { apiKey: 'fresh-key' },
    identity,
    // Default to a fresh mint: most boot tests exercise a bot coming into
    // existence, which is when COMMY_SUBSCRIBE seeds. The already-existing
    // case — a pinned bot on its second launch — is driven by the option.
    origin: options.identityOrigin ?? 'minted',
  }
  const identityPort: IdentityPort = {
    currentIdentity: () => Effect.succeed(identity),
    credentialRejected: () => Effect.succeed(false),
    acquire: (name) =>
      Effect.suspend(() => {
        events.push(`acquire(${name})`)
        acquired.push(name)
        if (options.acquireError !== undefined) return Effect.die(options.acquireError)
        const failure = pendingFailures.shift()
        if (failure !== undefined) return Effect.fail(failure)
        return Effect.succeed(acquiredIdentity)
      }),
    release: () => Effect.void,
    resolve: () => Effect.succeedNone,
  }
  const publisher: MessagePublisher = {
    post: () => Effect.die(new Error('unused fake')),
    edit: () => Effect.void,
    editingAvailable: options.editingAvailable ?? (() => Effect.succeed(true)),
    react: () => Effect.void,
    unreact: () => Effect.void,
    resolveThread: () => Effect.void,
    unresolveThread: () => Effect.void,
    setChannelDescription: () => Effect.void,
  }
  const inbox: MessageInbox = {
    subscribe: (target: SubscriptionTarget) =>
      Effect.suspend(() => {
        events.push('subscribe')
        if (options.subscribeError !== undefined) return Effect.fail(options.subscribeError)
        subscribed.push(target)
        return Effect.void
      }),
    unsubscribe: (_target: SubscriptionTarget) => Effect.void,
    // What the realm would report back: a subscription row names a channel, so
    // every narrow this fake was handed reads back as its channel.
    subscriptions: () =>
      Effect.succeed(
        subscribed.map((target) =>
          typeof target === 'string' ? target : (target.channel as ChannelName),
        ),
      ),
    settingsChanges: () => Stream.empty,
    events: () => Stream.empty,
    replay: (_since: TimestampType) => Effect.succeed([]),
  }
  const history: HistoryReader = {
    readChannel: (_channel: ChannelName, _range: Range) => Effect.succeed([]),
    readThread: (_channel: ChannelName, _threadName, _range?: Range) => Effect.succeed([]),
    recentThreads: () => Effect.succeed([]),
    messagePermalink: () => Effect.succeedNone,
  }
  const directory: Directory = {
    listAgents: () => Effect.succeed([]),
    listHumans: () => Effect.succeed([]),
    listChannels: () => Effect.succeed([]),
    channelDescription: () => Effect.succeedNone,
    presence: (_id: Identity): Effect.Effect<Presence> => Effect.succeed('offline'),
  }
  const adapter = completeAsSubstrate(
    { identity: identityPort, publisher, inbox, history, directory },
    {
      close: async () => {
        closes.count += 1
      },
    },
  )
  return { adapter, calls: { acquired, closes, subscribed, events } }
}

test('main resolves cleanly when given a valid env', async () => {
  const fake = buildFakeAdapter()
  const exit = await runProgram(validEnv, fake.adapter)
  expect(Exit.isSuccess(exit)).toBe(true)
  expect(fake.calls.acquired).toEqual(['myproject-concierge'])
  expect(fake.calls.closes.count).toBe(1)
})

test('main propagates EnvConfigError when env is invalid', async () => {
  const fake = buildFakeAdapter()
  // Invalid env fails the parse-gated adapter layer build, so the adapter
  // is never acquired and `close()` never fires — as in production where
  // ZulipAdapterLive can't construct without valid config.
  const exit = await runProgram({}, fake.adapter)
  expect(failureValue(exit)).toBeInstanceOf(EnvConfigError)
  expect(fake.calls.acquired).toEqual([])
  expect(fake.calls.closes.count).toBe(0)
})

test('main fails boot with EnvConfigError when COMMY_DOWNLOAD_DIR is set but not a directory', async () => {
  const fake = buildFakeAdapter()
  // Operator misconfig — validated once at boot (a FileSystem stat), so a
  // bad base fails the whole boot loudly rather than surfacing per download.
  const exit = await runProgram(
    { ...validEnv, COMMY_DOWNLOAD_DIR: '/commy-download-dir-does-not-exist-xyz' },
    fake.adapter,
  )
  const error = failureValue(exit)
  expect(error).toBeInstanceOf(EnvConfigError)
  expect((error as EnvConfigError).message).toContain('COMMY_DOWNLOAD_DIR')
})

test('main boots cleanly when COMMY_DOWNLOAD_DIR points at an existing directory', async () => {
  const fake = buildFakeAdapter()
  const exit = await runProgram({ ...validEnv, COMMY_DOWNLOAD_DIR: tmpdir() }, fake.adapter)
  expect(Exit.isSuccess(exit)).toBe(true)
  expect(fake.calls.acquired).toEqual(['myproject-concierge'])
})

test('main fails boot with EnvConfigError when COMMY_UPLOAD_DIR is set but not a directory', async () => {
  const fake = buildFakeAdapter()
  const exit = await runProgram(
    { ...validEnv, COMMY_UPLOAD_DIR: '/commy-upload-dir-does-not-exist-xyz' },
    fake.adapter,
  )
  const error = failureValue(exit)
  expect(error).toBeInstanceOf(EnvConfigError)
  expect((error as EnvConfigError).message).toContain('COMMY_UPLOAD_DIR')
})

test('main boots cleanly when COMMY_UPLOAD_DIR points at an existing directory', async () => {
  const fake = buildFakeAdapter()
  const exit = await runProgram({ ...validEnv, COMMY_UPLOAD_DIR: tmpdir() }, fake.adapter)
  expect(Exit.isSuccess(exit)).toBe(true)
})

test('main writes acquire failure to stderr in the canonical format, fails boot, still closes adapter', async () => {
  const fake = buildFakeAdapter({ acquireError: new Error('substrate rejected acquire') })
  const stderr: string[] = []
  // Exit-code-1 is runMain's defaultTeardown (framework behaviour, not
  // re-tested); the boot Effect failing is what the test pins.
  const exit = await runProgram(validEnv, fake.adapter, { loggerLayer: captureLogger(stderr) })
  expect(stderr).toEqual([
    'commy plugin: acquire("myproject-concierge") failed: substrate rejected acquire',
  ])
  expect(Exit.isFailure(exit)).toBe(true)
  expect(fake.calls.acquired).toEqual(['myproject-concierge'])
  expect(fake.calls.closes.count).toBe(1)
})

// A seat that boots while the realm is unreachable retries rather than dying,
// because the host caches a failed MCP connection for the rest of its session.
const unreachable = () =>
  new IdentityError({
    operation: 'acquire',
    cause: new Error('Transport error (GET https://zulip.example.com/api/v1/users)'),
    transient: true,
  })

const runProgramOnTestClock = (
  env: Record<string, string | undefined>,
  adapter: ZulipAdapter,
  params: ProgramParams,
  elapsed: Duration.Input,
) =>
  Effect.runPromiseExit(
    Effect.gen(function* () {
      const fiber = yield* Effect.forkChild(provideProgram(env, adapter, params))
      yield* TestClock.adjust(elapsed)
      return yield* Fiber.join(fiber)
    }).pipe(Effect.provide(TestClock.layer())),
  )

test('boot retries an unreachable realm and comes up once it answers', async () => {
  const fake = buildFakeAdapter({ acquireFailures: [unreachable(), unreachable()] })
  const logs: string[] = []
  const exit = await runProgramOnTestClock(
    validEnv,
    fake.adapter,
    { loggerLayer: captureLogger(logs), readGitContext: () => Effect.succeed(NotInRepo()) },
    '1 minute',
  )
  expect(Exit.isSuccess(exit)).toBe(true)
  expect(fake.calls.acquired).toEqual([
    'myproject-concierge',
    'myproject-concierge',
    'myproject-concierge',
  ])
  expect(logs.filter((line) => line.includes('could not reach the realm'))).toHaveLength(2)
})

test('boot keeps retrying a realm that stays unreachable, long after the host startup timeout', async () => {
  const fake = buildFakeAdapter({
    acquireFailures: Array.from({ length: 1000 }, unreachable),
  })
  const stillRunning = await Effect.runPromise(
    Effect.gen(function* () {
      const fiber = yield* Effect.forkChild(provideProgram(validEnv, fake.adapter))
      yield* TestClock.adjust('10 minutes')
      const exit = fiber.pollUnsafe()
      yield* Fiber.interrupt(fiber)
      return exit === undefined
    }).pipe(Effect.provide(TestClock.layer())),
  )
  expect(stillRunning).toBe(true)
  expect(fake.calls.acquired.length).toBeGreaterThan(20)
  expect(fake.calls.closes.count).toBe(1)
})

test('boot does not wait on a realm that never answers the editing-setting probe', async () => {
  const fake = buildFakeAdapter({ editingAvailable: () => Effect.never })
  const exit = await runProgramOnTestClock(
    validEnv,
    fake.adapter,
    { readGitContext: () => Effect.succeed(NotInRepo()) },
    '1 minute',
  )
  expect(Exit.isSuccess(exit)).toBe(true)
  expect(fake.calls.acquired).toEqual(['myproject-concierge'])
})

test('boot does not retry a realm that refuses the sign-in', async () => {
  const fake = buildFakeAdapter({
    acquireFailures: [
      new IdentityError({
        operation: 'acquire',
        cause: new Error('Invalid API key'),
        transient: false,
      }),
    ],
  })
  const stderr: string[] = []
  const exit = await runProgram(validEnv, fake.adapter, { loggerLayer: captureLogger(stderr) })
  expect(Exit.isFailure(exit)).toBe(true)
  expect(fake.calls.acquired).toEqual(['myproject-concierge'])
  expect(stderr).toEqual(['commy plugin: acquire("myproject-concierge") failed: Invalid API key'])
})

test('lazy mode (cc-<8> from session id) does NOT acquire at boot', async () => {
  // when COMMY_BOT_NAME is unset and we fall back to
  // cc-<first-8-of-session-id>, the plugin boots without minting a
  // bot. Acquire is deferred to the first attribution-producing
  // tool call. Even an acquireError-rigged adapter must not see a
  // call during boot.
  const fake = buildFakeAdapter({ acquireError: new Error('would have rejected') })
  const stderr: string[] = []
  const env = {
    ZULIP_SITE: 'https://zulip.example.com',
    ZULIP_MINTER_EMAIL: 'minter-bot@zulip.example.com',
    ZULIP_MINTER_API_KEY: 'kkkkkkkkkkkkkkkkkkkkkkkkkkkkkkk1',
    CLAUDE_CODE_SESSION_ID: 'abcdef12-3456-4789-89ab-cdef01234567',
  }
  const exit = await runProgram(env, fake.adapter, { loggerLayer: captureLogger(stderr) })
  // No acquire call, no acquire-failure stderr, clean boot, adapter still
  // closed.
  expect(Exit.isSuccess(exit)).toBe(true)
  expect(fake.calls.acquired).toEqual([])
  expect(stderr).toEqual([])
  expect(fake.calls.closes.count).toBe(1)
})

// A seat asked to hold subscriptions mints at boot rather than at its first
// action, and the reason is structural: receiving needs an events queue, and a
// queue is realm state that needs a principal to hold it. So COMMY_SUBSCRIBE is
// what pulls an otherwise-lazy ephemeral seat into existence early — and the
// seeding rides that mint.
test('lazy mode mints at boot when COMMY_SUBSCRIBE gives the seat something to hold', async () => {
  const fake = buildFakeAdapter()
  const env = {
    ...lazyEnv,
    COMMY_SUBSCRIBE: 'home',
  }
  const logs: string[] = []
  await runProgram(env, fake.adapter, {
    loggerLayer: captureLogger(logs),
    readGitContext: () => Effect.succeed(NotInRepo()),
  })
  expect(fake.calls.acquired).toEqual(['cc-abcdef12'])
  expect(fake.calls.subscribed).toEqual([decodeChannelNameSync('home')])
  expect(fake.calls.closes.count).toBe(1)
  // The one positive trace that the bootstrap ran. It appears at most once in a
  // bot's life, so its absence on a later boot is the design, not a fault.
  expect(logs).toEqual(['commy plugin: applied 1 boot-time subscribe target(s): home'])
})

test('a seat minted at boot is named after the project it was launched in', async () => {
  const fake = buildFakeAdapter()
  const launchCwd = '/home/x/myproject'
  await runProgram({ ...lazyEnv, COMMY_SUBSCRIBE: 'home' }, fake.adapter, {
    launchCwd,
    readGitContext: (cwd) =>
      Effect.succeed(
        cwd === launchCwd
          ? InRepo({ gitRoot: launchCwd, remoteBasename: Option.some('myproject') })
          : NotInRepo(),
      ),
  })
  expect(fake.calls.acquired).toEqual(['cc-myproject-abcdef12'])
})

test('lazy mode does NOT mint at boot when COMMY_SUBSCRIBE is unset', async () => {
  // The mirror of the test above, and the line the optimisation lives on: a
  // seat the realm holds nothing for stays identity-free until it acts.
  const fake = buildFakeAdapter()
  await runProgram(lazyEnv, fake.adapter, {
    readGitContext: () => Effect.succeed(NotInRepo()),
  })
  expect(fake.calls.acquired).toEqual([])
  expect(fake.calls.subscribed).toEqual([])
})

// An ephemeral seat signs in at boot the way a pinned one does: after the
// server connects, so a slow realm cannot outlast the host's startup timeout, and
// retrying a realm that cannot answer yet, so the seat is not left deaf.
const rateLimited = () =>
  new IdentityError({
    operation: 'acquire',
    cause: new Error('rate-limited: the realm still refused this call after commy waited 60s'),
    transient: true,
  })

test('an ephemeral seat whose boot-time sign-in is rate-limited gets its subscriptions once the limit clears', async () => {
  const fake = buildFakeAdapter({ acquireFailures: [rateLimited(), rateLimited()] })
  const logs: string[] = []
  const exit = await runProgramOnTestClock(
    { ...lazyEnv, COMMY_SUBSCRIBE: 'home' },
    fake.adapter,
    { loggerLayer: captureLogger(logs), readGitContext: () => Effect.succeed(NotInRepo()) },
    '1 minute',
  )
  expect(Exit.isSuccess(exit)).toBe(true)
  expect(fake.calls.acquired).toEqual(['cc-abcdef12', 'cc-abcdef12', 'cc-abcdef12'])
  expect(fake.calls.subscribed).toEqual([decodeChannelNameSync('home')])
  expect(logs).toEqual([
    'commy plugin: boot-time sign-in could not reach the realm: rate-limited: the realm still refused this call after commy waited 60s',
    'commy plugin: boot-time sign-in could not reach the realm: rate-limited: the realm still refused this call after commy waited 60s',
    'commy plugin: applied 1 boot-time subscribe target(s): home',
  ])
})

test('an ephemeral seat does not retry a boot-time sign-in the realm refuses', async () => {
  const fake = buildFakeAdapter({
    acquireFailures: [
      new IdentityError({
        operation: 'acquire',
        cause: new Error('Invalid API key'),
        transient: false,
      }),
    ],
  })
  const logs: string[] = []
  const exit = await runProgramOnTestClock(
    { ...lazyEnv, COMMY_SUBSCRIBE: 'home' },
    fake.adapter,
    { loggerLayer: captureLogger(logs), readGitContext: () => Effect.succeed(NotInRepo()) },
    '1 minute',
  )
  expect(Exit.isSuccess(exit)).toBe(true)
  expect(fake.calls.acquired).toEqual(['cc-abcdef12'])
  expect(fake.calls.subscribed).toEqual([])
  expect(logs).toEqual([
    'commy plugin: boot-time subscribe could not bind an identity, so no subscriptions were ' +
      'applied yet — this seat will not receive channel traffic until it acts. Invalid API key',
  ])
})

test('an ephemeral seat signs in at boot only after the server connects', async () => {
  const fake = buildFakeAdapter()
  const [serverTransport] = InMemoryTransport.createLinkedPair()
  const start = serverTransport.start.bind(serverTransport)
  serverTransport.start = () => {
    fake.calls.events.push('handshake')
    return start()
  }
  await runProgram({ ...lazyEnv, COMMY_SUBSCRIBE: 'home' }, fake.adapter, {
    transport: serverTransport,
    readGitContext: () => Effect.succeed(NotInRepo()),
  })
  expect(fake.calls.events.slice(0, 2)).toEqual(['handshake', 'acquire(cc-abcdef12)'])
})

// ─── COMMY_SUBSCRIBE is a once-per-bot bootstrap (comms-g5zh.4 / comms-g5zh.8) ──
// Graeme's rulings: nix bootstraps the bot ACCOUNT and the bot owns its
// subscriptions once it exists (2026-07-20); and a bot that comes out of an
// upgrade with no subscriptions of its own is LEFT empty rather than
// bootstrapped, because a bot that wants subscriptions can subscribe
// (2026-07-31). Together those make the origin of the bind the whole test —
// there is nothing to remember between boots, so nothing is remembered.

test('COMMY_SUBSCRIBE is inert on a bot that already exists', async () => {
  // The bead's acceptance and the fleet's steady state: a pinned pane
  // relaunching. The tokens are not re-applied, and an operator who edits them
  // is told so rather than left reading silence.
  const fake = buildFakeAdapter({ identityOrigin: 'existing' })
  const logs: string[] = []
  await runProgram({ ...validEnv, COMMY_SUBSCRIBE: 'home' }, fake.adapter, {
    loggerLayer: captureLogger(logs),
    readGitContext: () => Effect.succeed(NotInRepo()),
  })
  expect(fake.calls.acquired).toEqual(['myproject-concierge'])
  expect(fake.calls.subscribed).toEqual([])
  expect(logs).toEqual([
    'commy plugin: COMMY_SUBSCRIBE not applied — myproject-concierge already exists and owns its ' +
      'subscriptions. Editing COMMY_SUBSCRIBE for a bot that already exists has no effect; change ' +
      'its subscriptions through the bot.',
  ])
})

test('an already-minted bot with no subscriptions of its own is left alone, not bootstrapped', async () => {
  // comms-g5zh.8 as ruled. Every pinned bot crossing this upgrade has an empty
  // own-subscription set — before this architecture the MINTER held the
  // subscriptions, so no bot ever had any of its own. Bootstrapping them would
  // resurrect subscriptions their agents may have dropped on purpose; a bot
  // that wants subscriptions subscribes.
  const fake = buildFakeAdapter({ identityOrigin: 'existing' })
  await runProgram({ ...validEnv, COMMY_SUBSCRIBE: 'home' }, fake.adapter, {
    readGitContext: () => Effect.succeed(NotInRepo()),
  })
  expect(fake.calls.subscribed).toEqual([])
})

test('a freshly minted bot is bootstrapped', async () => {
  // The other half of the same rule, and the only path that ever applies the
  // tokens. A bot an administrator deleted and that we have since re-minted
  // under the same name reaches here too — it is a new bot with no
  // subscriptions, and the realm says so.
  const fake = buildFakeAdapter({ identityOrigin: 'minted' })
  await runProgram({ ...validEnv, COMMY_SUBSCRIBE: 'home' }, fake.adapter, {
    readGitContext: () => Effect.succeed(NotInRepo()),
  })
  expect(fake.calls.subscribed).toEqual([decodeChannelNameSync('home')])
})

test('main acquire failure stringifies non-Error rejections', async () => {
  const fake = buildFakeAdapter({ acquireError: 'plain string rejection' })
  const stderr: string[] = []
  const exit = await runProgram(validEnv, fake.adapter, { loggerLayer: captureLogger(stderr) })
  expect(stderr).toEqual([
    'commy plugin: acquire("myproject-concierge") failed: plain string rejection',
  ])
  expect(Exit.isFailure(exit)).toBe(true)
})

test('main does not subscribe when acquire fails', async () => {
  const fake = buildFakeAdapter({ acquireError: new Error('boom') })
  const env = {
    ...validEnv,
    COMMY_SUBSCRIBE: 'home',
  }
  await runProgram(env, fake.adapter, { loggerLayer: captureLogger([]) })
  expect(fake.calls.subscribed).toEqual([])
})

// No project slug resolves, so the Type-1 default set is empty and nothing is
// subscribed at all. The seat is not deaf: mentions of it arrive unconditionally.
test('main subscribes nothing when COMMY_SUBSCRIBE is unset and no project is set', async () => {
  const fake = buildFakeAdapter()
  await runProgram(validEnv, fake.adapter, { readGitContext: () => Effect.succeed(NotInRepo()) })
  expect(fake.calls.subscribed).toEqual([])
})

test('main drives a real memory adapter through acquire + env subscribe + close', async () => {
  // `runProgram` provides SessionBinderLive and the program installs into it,
  // so the adapter must read its binder through that same holder.
  const binderRef = await Effect.runPromise(Ref.make<Option.Option<BindOnDemand>>(Option.none()))
  const adapter = await Effect.runPromise(memoryAdapter({ bindOnDemand: bindThrough(binderRef) }))
  const subscribed: SubscriptionTarget[] = []
  const realSubscribe = adapter.inbox.subscribe.bind(adapter.inbox)
  const spy: typeof adapter.inbox.subscribe = (target) =>
    Effect.sync(() => {
      subscribed.push(target)
    }).pipe(Effect.flatMap(() => realSubscribe(target)))
  let closes = 0
  const oneShotEvents: MessageInbox['events'] = () => Stream.empty
  const memoryAdapterAsZulipShape = completeAsSubstrate(
    { ...adapter, inbox: { ...adapter.inbox, subscribe: spy, events: oneShotEvents } },
    {
      close: async () => {
        closes += 1
      },
    },
  )
  const env = {
    ...validEnv,
    COMMY_SUBSCRIBE: 'home,home/payments',
  }
  const logs: string[] = []
  // The memory adapter's history is id-strict; the synthetic refs the
  // boot-time channels catch-up builds from token names
  // don't resolve. Capture the log so the test's stderr stays pristine.
  // The catch-up failure is non-fatal, and this test asserts only the
  // subscribe wiring — catch-up integration is covered by the
  // integration harness via its name-lenient history wrapper.
  await runProgram(
    env,
    memoryAdapterAsZulipShape,
    {
      loggerLayer: captureLogger(logs),
      readGitContext: () => Effect.succeed(NotInRepo()),
    },
    binderRef,
  )
  // No project → no Type-1 defaults; only the env tokens.
  expect(subscribed).toEqual([
    decodeChannelNameSync('home'),
    {
      channel: decodeChannelNameSync('home'),
      thread: decodeThreadNameSync('payments'),
    },
  ])
  expect(closes).toBe(1)
})

// ─── boot does not deadlock on the queue-resume verdict (comms-deg1) ──────────
// The ephemeral post-acquire hook BLOCKS on the resume verdict, and since
// subscriptions moved to the seat's own principal the boot-time subscribe binds
// — so that hook runs on the BOOT fiber. The verdict used to be reported only by
// the events producer, which `startEventPump` materialises as the LAST step of
// boot, so the boot fiber parked on a deferred only a step it would never reach
// could complete. Every ephemeral seat with COMMY_SUBSCRIBE set hung before
// announcing its tools.
//
// This test drives the real seam: a memory adapter whose `subscribe` binds
// through the same `bindOnDemand` holder the Zulip adapter uses, an events
// stream that never produces (standing in for a pump that has not started), and
// the production `ResumeOutcomeLive` — a genuinely uncompleted deferred. Before
// the fix this times out; a harness that pre-completes the verdict cannot see it.
test('boot completes for an ephemeral seat with COMMY_SUBSCRIBE and no resume verdict yet', async () => {
  const binderRef = await Effect.runPromise(Ref.make<Option.Option<BindOnDemand>>(Option.none()))
  const adapter = await Effect.runPromise(memoryAdapter({ bindOnDemand: bindThrough(binderRef) }))
  const neverProduces: MessageInbox['events'] = () => Stream.empty
  const substrate = completeAsSubstrate(
    { ...adapter, inbox: { ...adapter.inbox, events: neverProduces } },
    { close: async () => {} },
  )
  const exit = await Effect.runPromiseExit(
    Effect.promise(() =>
      runProgram(
        { ...lazyEnv, COMMY_SUBSCRIBE: 'home' },
        substrate,
        {
          loggerLayer: captureLogger([]),
          readGitContext: () => Effect.succeed(NotInRepo()),
        },
        binderRef,
      ),
    ).pipe(
      Effect.timeoutOrElse({
        duration: '5 seconds',
        orElse: () => Effect.fail('boot hung' as const),
      }),
    ),
  )
  expect(Exit.isSuccess(exit)).toBe(true)
})

// ─── a resumed seat is not held deaf by the resume verdict ───────────────────
// A seat that resumes under a session id commy has seen holds a stored queue
// state, so only the events producer can say whether that queue survived. The
// producer starts after the boot-time sign-in, so a sign-in that waits for the
// verdict never lets it start: the seat posts but receives nothing.
test('an ephemeral seat that resumes with COMMY_SUBSCRIBE receives on its subscribed topic', async () => {
  const binderRef = await Effect.runPromise(Ref.make<Option.Option<BindOnDemand>>(Option.none()))
  const adapter = await Effect.runPromise(memoryAdapter({ bindOnDemand: bindThrough(binderRef) }))
  const queueStateStore = createInMemoryQueueStateStore()
  await Effect.runPromise(
    queueStateStore.write(Option.getOrThrow(parseSessionId(lazyEnv.CLAUDE_CODE_SESSION_ID)), {
      queueId: 'queue-1',
      lastEventId: 5,
      renderings: { queueId: 'queue-2', lastEventId: 3 },
    }),
  )
  const peer: Identity = {
    id: decodeIdentityIdSync('peer-7'),
    name: decodeDisplayNameSync('peer'),
    kind: 'agent',
  }
  const message: InboundEvent = {
    kind: 'message-posted',
    message: {
      ref: {
        id: decodeMessageIdSync('resumed-1'),
        channel: {
          id: decodeChannelIdSync('home'),
          name: decodeChannelNameSync('home'),
          permalink: ChannelPermalinkSchema.make('https://zulip.example.com/#narrow/channel/home'),
        },
        thread: Option.none(),
        permalink: MessagePermalinkSchema.make(
          'https://zulip.example.com/#narrow/channel/home/near/resumed-1',
        ),
      },
      sender: peer,
      body: decodeMessageBodySync('after the resume'),
      ts: decodeTimestampSync(1715450000),
      mentions: [],
      reactions: [],
    },
  }
  const delivered: string[] = []
  const substrate = completeAsSubstrate(
    {
      ...adapter,
      inbox: { ...adapter.inbox, events: () => Stream.make(message) },
    },
    { close: async () => {} },
  )
  const exit = await Effect.runPromiseExit(
    provideProgram(
      { ...lazyEnv, COMMY_SUBSCRIBE: 'home' },
      substrate,
      {
        notifier: async (payload) => {
          delivered.push(payload.content)
        },
        readGitContext: () => Effect.succeed(NotInRepo()),
      },
      binderRef,
      queueStateStore,
    ).pipe(
      Effect.timeoutOrElse({
        duration: '3 seconds',
        orElse: () => Effect.fail('boot hung' as const),
      }),
    ),
  )
  expect(Exit.isSuccess(exit)).toBe(true)
  expect(delivered).toEqual(['after the resume'])
})

// ─── boot-time work never takes the seat back from a newer session ───────────
// The boot sign-in runs under the session id the seat was launched with. A tool
// call that moves the seat to a newer session while boot is still seeding must
// keep it: the seeding re-enters the bind seam, and binding the launch session
// again would release the newer session's bot.
test('boot-time seeding stands down once a tool call has moved the seat to a newer session', async () => {
  const binderRef = await Effect.runPromise(Ref.make<Option.Option<BindOnDemand>>(Option.none()))
  const adapter = await Effect.runPromise(memoryAdapter({ bindOnDemand: bindThrough(binderRef) }))
  const newerSession = Option.getOrThrow(parseSessionId('bbbbbbbb-3456-4789-89ab-cdef01234567'))
  const acquired: string[] = []
  const logs: string[] = []
  const exit = await Effect.runPromiseExit(
    Effect.gen(function* () {
      const bootSeeding = yield* Deferred.make<void>()
      const toolCallDone = yield* Deferred.make<void>()
      const subscribes = { count: 0 }
      const substrate = completeAsSubstrate(
        {
          ...adapter,
          identity: {
            ...adapter.identity,
            acquire: (name) =>
              Effect.sync(() => acquired.push(name)).pipe(
                Effect.andThen(adapter.identity.acquire(name)),
              ),
          },
          inbox: {
            ...adapter.inbox,
            events: () => Stream.empty,
            // Hold the boot seed's subscribe until the tool call has moved the seat.
            subscribe: (target) =>
              Effect.suspend(() =>
                subscribes.count++ === 0
                  ? Deferred.succeed(bootSeeding, undefined).pipe(
                      Effect.andThen(Deferred.await(toolCallDone)),
                      Effect.andThen(adapter.inbox.subscribe(target)),
                    )
                  : adapter.inbox.subscribe(target),
              ),
          },
        },
        { close: async () => {} },
      )
      const boot = yield* Effect.forkChild(
        provideProgram(
          { ...lazyEnv, COMMY_SUBSCRIBE: 'home' },
          substrate,
          { loggerLayer: captureLogger(logs), readGitContext: () => Effect.succeed(NotInRepo()) },
          binderRef,
        ),
      )
      yield* Deferred.await(bootSeeding)
      const bindForToolCall = Option.getOrThrow(yield* Ref.get(binderRef))
      yield* withSessionContext(bindForToolCall, {
        sessionId: newerSession,
        project: undefined,
        mayTakeSeat: true,
      })
      yield* Deferred.succeed(toolCallDone, undefined)
      return yield* Fiber.join(boot)
    }).pipe(
      Effect.timeoutOrElse({
        duration: '5 seconds',
        orElse: () => Effect.fail('boot hung' as const),
      }),
    ),
  )
  expect(Exit.isSuccess(exit)).toBe(true)
  expect(acquired).toEqual(['cc-abcdef12', 'cc-bbbbbbbb'])
  expect(
    logs.some((line) => line.startsWith('commy plugin: COMMY_SUBSCRIBE seeding failed at mint:')),
  ).toBe(true)
})

// ─── a listen-only seat catches up at boot (comms-9iro) ──────────────────────
// The defect: a seat that only listens never posts, so under deferred identity
// it never acquired, so the REST catch-up gated behind acquire never ran and its
// downtime backlog was lost. Both halves dissolve once subscribing binds — the
// seat acquires at boot, and the hook that carries catch-up fires there. Pinned
// here because this landing rewrites that boot-bind ordering: the property is
// held by the order of steps, and nothing else would notice it changing.
test('a listen-only seat runs its catch-up at boot, with zero tool calls', async () => {
  const binderRef = await Effect.runPromise(Ref.make<Option.Option<BindOnDemand>>(Option.none()))
  const adapter = await Effect.runPromise(memoryAdapter({ bindOnDemand: bindThrough(binderRef) }))
  const caughtUpChannels: string[] = []
  const substrate = completeAsSubstrate(
    {
      ...adapter,
      inbox: { ...adapter.inbox, events: () => Stream.empty },
      history: {
        ...adapter.history,
        readChannel: (channel: ChannelName, _range: Range) =>
          Effect.sync(() => {
            caughtUpChannels.push(channel as string)
            return []
          }),
      },
    },
    { close: async () => {} },
  )
  await runProgram(
    { ...lazyEnv, COMMY_SUBSCRIBE: 'home' },
    substrate,
    {
      loggerLayer: captureLogger([]),
      readGitContext: () => Effect.succeed(NotInRepo()),
    },
    binderRef,
  )
  // The channel catch-up skimmed the seat's boot-time narrow without a single
  // tool call: COMMY_SUBSCRIBE bound the seat at boot, and the post-acquire hook
  // that carries catch-up ran there.
  expect(caughtUpChannels).toEqual(['home'])
})

// ─── a quiet seat keeps its identity until it exits ───────────────────────────
// The defect: a seat that made no posting or reacting call for an hour had its
// bot released while its child was still alive. The events queue belongs to
// the seat's own bot, so the seat went deaf; a seat blocked waiting for an
// answer is exactly the one that makes no calls. Its next post then re-acquired
// and replayed hours of history at it. The stream below stands in for that
// queue: it delivers only while the seat still holds its identity.
test('a seat that makes no tool call for hours keeps its identity and goes on receiving', async () => {
  const binderRef = await Effect.runPromise(Ref.make<Option.Option<BindOnDemand>>(Option.none()))
  const adapter = await Effect.runPromise(memoryAdapter({ bindOnDemand: bindThrough(binderRef) }))
  const lifecycle: string[] = []
  let holdsIdentity = false
  const peer: Identity = {
    id: decodeIdentityIdSync('peer-7'),
    name: decodeDisplayNameSync('peer'),
    kind: 'agent',
  }
  const answer: InboundEvent = {
    kind: 'message-posted',
    message: {
      ref: {
        id: decodeMessageIdSync('answer-1'),
        channel: {
          id: decodeChannelIdSync('home'),
          name: decodeChannelNameSync('home'),
          permalink: ChannelPermalinkSchema.make('https://zulip.example.com/#narrow/channel/home'),
        },
        thread: Option.none(),
        permalink: MessagePermalinkSchema.make(
          'https://zulip.example.com/#narrow/channel/home/near/answer-1',
        ),
      },
      sender: peer,
      body: decodeMessageBodySync('the answer'),
      ts: decodeTimestampSync(1715450000),
      mentions: [],
      reactions: [],
    },
  }
  const substrate = completeAsSubstrate(
    {
      ...adapter,
      identity: {
        ...adapter.identity,
        acquire: (name) =>
          adapter.identity.acquire(name).pipe(
            Effect.tap(() =>
              Effect.sync(() => {
                holdsIdentity = true
                lifecycle.push('acquire')
              }),
            ),
          ),
        release: (opts) =>
          adapter.identity.release(opts).pipe(
            Effect.tap(() =>
              Effect.sync(() => {
                holdsIdentity = false
                lifecycle.push('release')
              }),
            ),
          ),
      },
      inbox: {
        ...adapter.inbox,
        events: () =>
          Stream.fromEffect(TestClock.adjust(Duration.hours(3))).pipe(
            Stream.flatMap(() => (holdsIdentity ? Stream.make(answer) : Stream.empty)),
          ),
      },
      history: { ...adapter.history, readChannel: () => Effect.succeed([]) },
    },
    { close: async () => {} },
  )
  const exit = await Effect.runPromiseExit(
    provideProgram(
      { ...lazyEnv, COMMY_SUBSCRIBE: 'home' },
      substrate,
      {
        notifier: async (payload) => {
          lifecycle.push(`delivered ${payload.content}`)
        },
        readGitContext: () => Effect.succeed(NotInRepo()),
      },
      binderRef,
    ).pipe(Effect.provide(TestClock.layer())),
  )
  expect(Exit.isSuccess(exit)).toBe(true)
  expect(lifecycle).toEqual(['acquire', 'delivered the answer', 'release'])
})

test('main aborts non-zero when COMMY_SUBSCRIBE contains a malformed token', async () => {
  const fake = buildFakeAdapter()
  const env = {
    ...validEnv,
    COMMY_SUBSCRIBE: 'home,home/,llm-feed',
  }
  const exit = await runProgram(env, fake.adapter, {
    readGitContext: () => Effect.succeed(NotInRepo()),
  })
  expect(Exit.isFailure(exit)).toBe(true)
  expect(String((failureValue(exit) as { message?: string }).message)).toMatch(
    /invalid subscribe token/,
  )
  // No project → no Type-1 defaults. The env channel sub lands, then the parser
  // aborts on the malformed token before reaching `llm-feed`.
  expect(fake.calls.subscribed).toEqual([decodeChannelNameSync('home')])
  expect(fake.calls.closes.count).toBe(1)
})

test('main applies env-driven subscriptions in order after acquire and Type-1 defaults', async () => {
  const fake = buildFakeAdapter()
  const env = {
    ...validEnv,
    COMMY_SUBSCRIBE: 'home,home/payments',
  }
  await runProgram(env, fake.adapter, { readGitContext: () => Effect.succeed(NotInRepo()) })
  expect(fake.calls.acquired).toEqual(['myproject-concierge'])
  // No project → no Type-1 defaults.
  expect(fake.calls.subscribed).toEqual([
    decodeChannelNameSync('home'),
    {
      channel: decodeChannelNameSync('home'),
      thread: decodeThreadNameSync('payments'),
    },
  ])
  expect(fake.calls.closes.count).toBe(1)
})

// ─── Type-1 default sub set for project concierges ──────────────

test('persistent mode + project registers Type-1 defaults (new-topics + thread/general)', async () => {
  const fake = buildFakeAdapter()
  const env = { ...validEnv, COMMY_PROJECT: 'foo' }
  await runProgram(env, fake.adapter)
  expect(fake.calls.acquired).toEqual(['myproject-concierge'])
  expect(fake.calls.subscribed).toEqual([
    {
      kind: 'new-topics-in-channel',
      channel: decodeChannelNameSync('foo'),
    },
    {
      channel: decodeChannelNameSync('foo'),
      thread: decodeThreadNameSync('general'),
    },
  ])
})

test('persistent mode without project registers no narrows at all', async () => {
  const fake = buildFakeAdapter()
  // Inject readGitContext so the worktree's own git context can't
  // accidentally resolve a project slug for the boot-time defaults.
  await runProgram(validEnv, fake.adapter, { readGitContext: () => Effect.succeed(NotInRepo()) })
  expect(fake.calls.subscribed).toEqual([])
})

test('Type-1 defaults register after acquire and before COMMY_SUBSCRIBE entries', async () => {
  const fake = buildFakeAdapter()
  const env = {
    ...validEnv,
    COMMY_PROJECT: 'foo',
    COMMY_SUBSCRIBE: 'home',
  }
  await runProgram(env, fake.adapter)
  expect(fake.calls.events.indexOf('acquire(myproject-concierge)')).toBeLessThan(
    fake.calls.events.indexOf('subscribe'),
  )
  expect(fake.calls.subscribed).toEqual([
    {
      kind: 'new-topics-in-channel',
      channel: decodeChannelNameSync('foo'),
    },
    {
      channel: decodeChannelNameSync('foo'),
      thread: decodeThreadNameSync('general'),
    },
    decodeChannelNameSync('home'),
  ])
})

test('Type-1 defaults do not register when acquire fails', async () => {
  const fake = buildFakeAdapter({ acquireError: new Error('boom') })
  const env = { ...validEnv, COMMY_PROJECT: 'foo' }
  await runProgram(env, fake.adapter, { loggerLayer: captureLogger([]) })
  expect(fake.calls.subscribed).toEqual([])
})

test('Type-1 defaults are skipped in ephemeral mode (Type-2 onAcquire owns that path)', async () => {
  // Ephemeral mode: COMMY_BOT_NAME unset, no acquire at boot, so
  // no Type-1 defaults either. COMMY_PROJECT is irrelevant here —
  // even if set, the boot-time path skips Type-1 wholesale.
  const fake = buildFakeAdapter()
  const env = {
    ZULIP_SITE: 'https://zulip.example.com',
    ZULIP_MINTER_EMAIL: 'minter-bot@zulip.example.com',
    ZULIP_MINTER_API_KEY: 'kkkkkkkkkkkkkkkkkkkkkkkkkkkkkkk1',
    COMMY_PROJECT: 'foo',
    CLAUDE_CODE_SESSION_ID: 'abcdef12-3456-4789-89ab-cdef01234567',
  }
  await runProgram(env, fake.adapter)
  expect(fake.calls.acquired).toEqual([])
  expect(fake.calls.subscribed).toEqual([])
})

test('Type-1 default failure is logged + continues — does not crash boot', async () => {
  // Substrate-side subscribe rejects; we should log and proceed so a
  // transient Zulip hiccup never refuses concierge boot. The bot is
  // already minted at this point — refusing service over a missing
  // default would be worse than the missing default.
  const fake = buildFakeAdapter()
  let calls = 0
  const failingInbox: MessageInbox = {
    ...fake.adapter.inbox,
    subscribe: (_target: SubscriptionTarget) =>
      Effect.suspend(() => {
        calls += 1
        if (calls === 1)
          return Effect.fail(
            new InboxError({
              operation: 'subscribe',
              cause: new Error('substrate transient'),
            }),
          )
        return Effect.void
      }),
  }
  const failingAdapter: ZulipAdapter = { ...fake.adapter, inbox: failingInbox }
  const env = { ...validEnv, COMMY_PROJECT: 'foo' }
  const log: string[] = []
  const exit = await runProgram(env, failingAdapter, { loggerLayer: captureLogger(log) })
  expect(Exit.isSuccess(exit)).toBe(true)
  expect(log.some((line) => line.includes('Type-1 default narrow registration failed'))).toBe(true)
})

// ─── exit on client disconnect ──────────────

test('a resolved shutdown signal unwinds a live event pump and closes the adapter', async () => {
  const fake = buildFakeAdapter()
  // Production's Zulip `events()` long-polls forever, so the pump parks on
  // `Effect.never` and only a signal unwinds it. Mirror that with a stream
  // that never ends: without a disconnect signal `makeProgram` would block
  // here forever — the orphaned-server leak.
  const liveAdapter: ZulipAdapter = {
    ...fake.adapter,
    inbox: { ...fake.adapter.inbox, events: () => Stream.never },
  }
  const exit = await runProgram(validEnv, liveAdapter, { shutdownSignal: Effect.void })
  expect(Exit.isSuccess(exit)).toBe(true)
  // The shutdown ran the scope finalizers: the adapter was closed exactly once.
  expect(fake.calls.closes.count).toBe(1)
}, 2000)

test('clientDisconnect resolves when stdin reaches EOF (end)', async () => {
  const stdin = new EventEmitter()
  const resolved = Effect.runPromise(clientDisconnect(stdin))
  stdin.emit('end')
  expect(await resolved).toBeUndefined()
})

test('clientDisconnect resolves when stdin closes', async () => {
  const stdin = new EventEmitter()
  const resolved = Effect.runPromise(clientDisconnect(stdin))
  stdin.emit('close')
  expect(await resolved).toBeUndefined()
})

test('clientDisconnect resolves once and detaches its listeners after EOF', async () => {
  const stdin = new EventEmitter()
  const resolved = Effect.runPromise(clientDisconnect(stdin))
  stdin.emit('end')
  // A later 'close' must not re-resume (no double-resume defect), and no
  // listener may linger on the shared stdin emitter.
  stdin.emit('close')
  expect(await resolved).toBeUndefined()
  expect(stdin.listenerCount('end')).toBe(0)
  expect(stdin.listenerCount('close')).toBe(0)
})
