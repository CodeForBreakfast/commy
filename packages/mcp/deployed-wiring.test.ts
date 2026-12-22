/**
 * The Claude Code production configuration, exercised end to end (comms-hsym).
 *
 * WHY THIS FILE EXISTS. Every other identity test in this suite asserts one
 * half of the supply chain against a model of the other half:
 *
 *   - `tools-session.test.ts` runs the real ephemeral cache and the real
 *     adapter, but hand-writes `session_id` into `callTool` arguments. It
 *     asserts the seam works GIVEN the argument arrives.
 *   - `hooks-manifest.test.ts` regex-scans `hooks.json`, `tools.ts` and
 *     `adapter.ts` and asserts they agree on paper. It executes nothing.
 *
 * Nothing composes them, so a change can be exhaustively green while the
 * chain that actually delivers an identity to a fleet seat is broken. That is
 * how #197 went 1182-green while changing what three tools do in production.
 *
 * WHAT THIS FILE DOES DIFFERENTLY. It does not construct the mechanism it is
 * asking about. Every link is the shipped artefact:
 *
 *   - the matcher and the hook command come from the real
 *     `clients/claude-code/hooks/hooks.json`;
 *   - the hand-over is performed by SPAWNING the real
 *     `hooks/hand-over-call.ts` with the manifest's own interpreter, fed a
 *     genuine PreToolUse event on stdin, and read back by the real server out
 *     of the state home the two share;
 *   - the server is the real `makeProgram`, whose type signature forces this
 *     rig to supply exactly production's requirement set — there is no
 *     friendlier subset available to reach for;
 *   - ephemeral mode is expressed the way deployment expresses it: by the
 *     ABSENCE of `COMMY_BOT_NAME` from the child env. `server.ts` decides
 *     which cache to build; this file does not name a cache constructor.
 *
 * The only substitution is the substrate itself (memory for Zulip), and the
 * memory adapter reaches `requireBound()` on the same six verbs the Zulip
 * adapter reaches `boundHttp()` on — so the bind decision observed here is the
 * deployed one, not a softer one.
 *
 * THE NEGATIVE CONTROLS ARE THE POINT. A green suite that would stay green
 * against severed wiring is the exact failure this file exists to end, so the
 * supply channels are severed on purpose below and the calls are asserted to
 * REFUSE. If someone deletes the matcher entry, or the hook stops leaving the
 * session where the server looks, those tests are what notice.
 */
import { afterAll, expect, test } from 'bun:test'
import { mkdirSync, mkdtempSync, readdirSync, rmSync, utimesSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { captureLogger } from '@commy/core/logging'
import { memoryAdapter } from '@commy/memory/adapter'
import { Client } from '@modelcontextprotocol/sdk/client/index.js'
import { InMemoryTransport } from '@modelcontextprotocol/sdk/inMemory.js'
import { Deferred, Effect, Layer, Option, Predicate, Ref, Stream } from 'effect'
import { parseEnv, substrateAdapterLayer } from './bootstrap.ts'
import { FileCallHandOverLive } from './call-hand-over.ts'
import { CursorStoreTag } from './cursor-store.ts'
import { completeAsSubstrate } from './memory-substrate.ts'
import { ResumeOutcome as ResumeOutcomeTag } from './resume-outcome.ts'
import { makeProgram } from './server.ts'
import type { BindOnDemand } from './session-binder.ts'
import { bindThrough, SessionBinder as SessionBinderTag } from './session-binder.ts'
import { SessionId as SessionIdTag, type SessionIdValue } from './session-id.ts'
import type { SubscribeIntent } from './subscribe-parser.ts'
import { type SubscriptionStore, SubscriptionStoreTag } from './subscription-store.ts'
import { testBootStoresLayer, testPlatformLayer } from './test-platform.ts'

const REPO_ROOT = join(import.meta.dir, '..', '..')
const PLUGIN_ROOT = join(REPO_ROOT, 'clients', 'claude-code')
const HOOKS_MANIFEST_PATH = join(PLUGIN_ROOT, 'hooks', 'hooks.json')

/** The state home every session on one machine shares. */
const STATE_HOME = mkdtempSync(join(tmpdir(), 'commy-deployed-state-'))
const CALLS_DIR = join(STATE_HOME, 'commy', 'calls')
afterAll(() => rmSync(STATE_HOME, { recursive: true, force: true }))

/** Claude Code namespaces a plugin's MCP tools; the matchers are written against this shape. */
const toolNameAsClaudeCodeSeesIt = (tool: string): string => `mcp__plugin_commy_commy__${tool}`

// UUID-shaped session ids: the SessionId brand demands UUID format, and the
// leading eight hex characters become the bot-name suffix.
const SID_CONVERSATION = 'aaaaaaaa-0000-4000-8000-000000000001'
const SID_AFTER_CLEAR = 'bbbbbbbb-0000-4000-8000-000000000002'

interface HookCommand {
  readonly type: string
  readonly command: string
  readonly args?: ReadonlyArray<string>
}

interface PreToolUseEntry {
  readonly matcher: string
  readonly hooks: ReadonlyArray<HookCommand>
}

interface HooksManifest {
  readonly hooks: { readonly PreToolUse?: ReadonlyArray<PreToolUseEntry> }
}

const readShippedHooksManifest = async (): Promise<HooksManifest> =>
  JSON.parse(await Bun.file(HOOKS_MANIFEST_PATH).text()) as HooksManifest

/** The PreToolUse event Claude Code pipes to a hook's stdin. */
interface PreToolUseEvent {
  readonly session_id?: string
  readonly cwd?: string
  readonly tool_name: string
  readonly tool_input: Readonly<Record<string, unknown>>
  readonly tool_use_id: string
}

/**
 * Reproduce Claude Code's PreToolUse stage: run each hook whose matcher
 * matches the tool name. A hook that says anything back could be changing the
 * call's input, which auto mode refuses, or deciding its permission, which is
 * the user's to decide. So every call this file makes requires silence.
 */
const runPreToolUseHooks = async (
  manifest: HooksManifest,
  event: PreToolUseEvent,
): Promise<void> => {
  for (const entry of manifest.hooks.PreToolUse ?? []) {
    if (!new RegExp(entry.matcher).test(event.tool_name)) continue
    for (const hook of entry.hooks) {
      const argv = [
        hook.command,
        // biome-ignore lint/suspicious/noTemplateCurlyInString: the literal placeholder Claude Code substitutes in a hook manifest
        ...(hook.args ?? []).map((arg) => arg.replaceAll('${CLAUDE_PLUGIN_ROOT}', PLUGIN_ROOT)),
      ]
      const proc = Bun.spawn(argv, {
        stdin: 'pipe',
        stdout: 'pipe',
        stderr: 'pipe',
        env: { ...process.env, XDG_STATE_HOME: STATE_HOME },
      })
      proc.stdin.write(JSON.stringify(event))
      await proc.stdin.end()
      const [stdout, stderr, exitCode] = await Promise.all([
        new Response(proc.stdout).text(),
        new Response(proc.stderr).text(),
        proc.exited,
      ])
      expect({ exitCode, stderr, stdout }).toEqual({ exitCode: 0, stderr: '', stdout: '' })
    }
  }
}

/**
 * The MCP child's environment as a fleet seat launches it. `COMMY_BOT_NAME` is
 * absent, which is how an operator asks for ephemeral mode; and
 * `CLAUDE_CODE_SESSION_ID` is absent, so the harness id reaches the server
 * only per call through the hook. Claude Code does set it, and the restart
 * test adds it back.
 */
const CLAUDE_CODE_CHILD_ENV: Record<string, string | undefined> = {
  ZULIP_SITE: 'https://zulip.example.com',
  ZULIP_MINTER_EMAIL: 'minter-bot@zulip.example.com',
  ZULIP_MINTER_API_KEY: 'kkkkkkkkkkkkkkkkkkkkkkkkkkkkkkk1',
  XDG_STATE_HOME: STATE_HOME,
}

interface ToolCallResult {
  readonly structuredContent?: unknown
  readonly isError?: boolean
}

interface DeployedSeat {
  /**
   * Call a tool the way a Claude Code seat calls it: the PreToolUse stage runs
   * whatever the manifest says to, then the arguments the model wrote go to the
   * server as they are, with the call's id in the request's metadata.
   */
  readonly callAsClaudeCode: (
    tool: string,
    modelArgs?: Record<string, unknown>,
    session?: { readonly sessionId?: string; readonly cwd?: string },
  ) => Promise<ToolCallResult>
  /** Run the PreToolUse stage for a call, and return what sends that call. */
  readonly prepareCall: (
    tool: string,
    modelArgs: Record<string, unknown>,
    session: { readonly sessionId?: string; readonly cwd?: string },
  ) => Promise<() => Promise<ToolCallResult>>
  /** The tool names this child advertises — the surface a seat actually sees. */
  readonly listTools: () => Promise<ReadonlyArray<string>>
  /** The name the substrate currently holds a binding for, read below the tool layer. */
  readonly boundName: () => Promise<string | undefined>
  readonly shutdown: () => Promise<void>
}

/**
 * What a second MCP child for the same conversation inherits from the first:
 * the session's persisted subscriptions, the directory the host launches it
 * in, and the session id the host puts in its environment.
 */
interface SeatRestart {
  readonly subscriptionStore?: SubscriptionStore
  readonly launchCwd?: string
  readonly env?: Record<string, string>
}

/**
 * Boot a real MCP child in the deployed configuration and give it a client
 * that goes through the PreToolUse stage.
 *
 * `manifest` is a parameter so the negative controls can sever a supply
 * channel and re-run the same assertions; every positive test passes the
 * shipped one.
 */
const bootDeployedSeat = async (
  manifest: HooksManifest,
  restart: SeatRestart = {},
): Promise<DeployedSeat> => {
  const binderRef = await Effect.runPromise(Ref.make<Option.Option<BindOnDemand>>(Option.none()))
  const base = await Effect.runPromise(memoryAdapter({ bindOnDemand: bindThrough(binderRef) }))
  await Effect.runPromise(base.seedChannel('home').pipe(Effect.orDie))

  // Unwinding the program means interrupting the pump's stream, exactly as a
  // SIGTERM does under runMain; the memory adapter's `events()` otherwise
  // parks forever, like production's long poll.
  const killSwitch = Deferred.makeUnsafe<void>()
  const adapter = completeAsSubstrate({
    ...base,
    inbox: {
      ...base.inbox,
      events: () => base.inbox.events().pipe(Stream.interruptWhen(Deferred.await(killSwitch))),
    },
  })

  const [serverTransport, clientTransport] = InMemoryTransport.createLinkedPair()
  const client = new Client(
    { name: 'commy-deployed-wiring-test', version: '0.0.0' },
    { capabilities: {} },
  )

  // The memory adapter never fires the resume-outcome hook, so the deferred the
  // ephemeral `onAcquire` awaits is pre-resolved; leaving it open would park the
  // first acquire rather than exercise it.
  const resumeOutcome = Deferred.makeUnsafe<boolean>()
  Deferred.doneUnsafe(resumeOutcome, Effect.succeed(false))
  const sessionIdDeferred = Deferred.makeUnsafe<SessionIdValue>()
  const inMemoryCursorStore = {
    read: () => Effect.succeedNone,
    write: () => Effect.void,
  }
  const subscriptionStore = restart.subscriptionStore ?? {
    read: () => Effect.succeedNone,
    write: () => Effect.void,
  }

  const runExit = Effect.runPromiseExit(
    makeProgram({
      transport: serverTransport,
      loggerLayer: captureLogger([]),
      ...(restart.launchCwd !== undefined ? { launchCwd: restart.launchCwd } : {}),
    }).pipe(
      Effect.provide(
        Layer.provideMerge(
          Layer.mergeAll(
            substrateAdapterLayer(parseEnv.pipe(Effect.as(adapter))),
            Layer.succeed(CursorStoreTag, inMemoryCursorStore),
            Layer.succeed(SubscriptionStoreTag, subscriptionStore),
            Layer.succeed(SessionIdTag, sessionIdDeferred),
            Layer.succeed(ResumeOutcomeTag, resumeOutcome),
            Layer.succeed(SessionBinderTag, binderRef),
            testBootStoresLayer(),
            FileCallHandOverLive,
            captureLogger([]),
          ),
          testPlatformLayer({ ...CLAUDE_CODE_CHILD_ENV, ...restart.env }),
        ),
      ),
    ),
  )

  await client.connect(clientTransport)

  const prepareCall: DeployedSeat['prepareCall'] = async (tool, modelArgs, session) => {
    const toolUseId = `toolu_${crypto.randomUUID()}`
    await runPreToolUseHooks(manifest, {
      ...(session.sessionId !== undefined ? { session_id: session.sessionId } : {}),
      ...(session.cwd !== undefined ? { cwd: session.cwd } : {}),
      tool_name: toolNameAsClaudeCodeSeesIt(tool),
      tool_input: modelArgs,
      tool_use_id: toolUseId,
    })
    return () =>
      client.callTool({
        name: tool,
        arguments: modelArgs,
        _meta: { 'claudecode/toolUseId': toolUseId },
      }) as Promise<ToolCallResult>
  }

  return {
    prepareCall,
    callAsClaudeCode: async (tool, modelArgs = {}, session = {}) => {
      const send = await prepareCall(tool, modelArgs, session)
      return send()
    },
    listTools: async () => (await client.listTools()).tools.map((tool) => tool.name),
    boundName: async () => {
      const exit = await Effect.runPromiseExit(base.identity.currentIdentity())
      return exit._tag === 'Success' ? (exit.value.name as string) : undefined
    },
    shutdown: async () => {
      Deferred.doneUnsafe(killSwitch, Effect.void)
      await client.close()
      await runExit
    },
  }
}

/**
 * The message of a refused tool call. The MCP client surfaces a server-side
 * refusal by throwing, so a test that only checked `isError` would pass
 * whatever happened; this insists the call did not succeed AND hands back the
 * text, so each caller can pin WHICH refusal it got rather than merely that
 * something went wrong.
 */
const refusalMessage = async (call: Promise<ToolCallResult>): Promise<string> => {
  const outcome = await call.then(
    (result) => ({ refused: false as const, result }),
    (error: unknown) => ({
      refused: true as const,
      message: Predicate.isError(error) ? error.message : String(error),
    }),
  )
  if (!outcome.refused) {
    throw new Error(`expected a refusal, but the call succeeded: ${JSON.stringify(outcome.result)}`)
  }
  return outcome.message
}

/** A directory that is deliberately not a git checkout, so the project probe finds nothing. */
const nonRepoCwd = (): { readonly path: string; readonly remove: () => void } => {
  const path = mkdtempSync(join(tmpdir(), 'commy-deployed-'))
  return { path, remove: () => rmSync(path, { recursive: true, force: true }) }
}

/** The shipped manifest with `post` removed from the alternation — one channel severed. */
const manifestWithoutPostInMatcher = (manifest: HooksManifest): HooksManifest => ({
  hooks: {
    PreToolUse: (manifest.hooks.PreToolUse ?? []).map((entry) => ({
      ...entry,
      matcher: entry.matcher.replace('post|', ''),
    })),
  },
})

test('a call leaves nothing behind once the server has taken what was handed over', async () => {
  const cwd = nonRepoCwd()
  const seat = await bootDeployedSeat(await readShippedHooksManifest())
  try {
    const send = await seat.prepareCall(
      'post',
      { channel_name: 'home', body: 'hello' },
      { sessionId: SID_CONVERSATION, cwd: cwd.path },
    )
    expect(readdirSync(CALLS_DIR)).toHaveLength(1)
    await send()
    expect(readdirSync(CALLS_DIR)).toEqual([])
  } finally {
    await seat.shutdown()
    cwd.remove()
  }
})

test('two sessions calling at once on one machine each keep their own identity', async () => {
  const cwd = nonRepoCwd()
  const manifest = await readShippedHooksManifest()
  const [first, second] = await Promise.all([
    bootDeployedSeat(manifest),
    bootDeployedSeat(manifest),
  ])
  const post = { channel_name: 'home', body: 'at the same time' }
  try {
    // Both hooks have run before either call is sent, and the calls go out in
    // the opposite order, so a hand-over that one session could take from
    // another would be taken here.
    const sendFirst = await first.prepareCall('post', post, {
      sessionId: SID_CONVERSATION,
      cwd: cwd.path,
    })
    const sendSecond = await second.prepareCall('post', post, {
      sessionId: SID_AFTER_CLEAR,
      cwd: cwd.path,
    })
    await Promise.all([sendSecond(), sendFirst()])
    expect(await first.boundName()).toBe('cc-aaaaaaaa')
    expect(await second.boundName()).toBe('cc-bbbbbbbb')
  } finally {
    await Promise.all([first.shutdown(), second.shutdown()])
    cwd.remove()
  }
})

test('a session and cwd the model writes into a call do not displace the calling session', async () => {
  const cwd = nonRepoCwd()
  const seat = await bootDeployedSeat(await readShippedHooksManifest())
  try {
    await seat.callAsClaudeCode(
      'post',
      { channel_name: 'home', body: 'hello', session_id: SID_AFTER_CLEAR, cwd: REPO_ROOT },
      { sessionId: SID_CONVERSATION, cwd: cwd.path },
    )
    expect(await seat.boundName()).toBe('cc-aaaaaaaa')
  } finally {
    await seat.shutdown()
    cwd.remove()
  }
})

test('a session keeps its seat when its cwd changes, and /clear then names the new cwd', async () => {
  const cwd = nonRepoCwd()
  const seat = await bootDeployedSeat(await readShippedHooksManifest())
  const post = { channel_name: 'home', body: 'hello' }
  try {
    await seat.callAsClaudeCode('post', post, { sessionId: SID_CONVERSATION, cwd: cwd.path })
    await seat.callAsClaudeCode('post', post, { sessionId: SID_CONVERSATION, cwd: REPO_ROOT })
    expect(await seat.boundName()).toBe('cc-aaaaaaaa')

    await seat.callAsClaudeCode('post', post, { sessionId: SID_AFTER_CLEAR, cwd: REPO_ROOT })
    expect(await seat.boundName()).toMatch(/^cc-.+-bbbbbbbb$/)
  } finally {
    await seat.shutdown()
    cwd.remove()
  }
})

/** Truncate every hand-over now waiting, as a hook that ran out of disk would. */
const truncateWaitingHandOvers = () => {
  for (const name of readdirSync(CALLS_DIR)) writeFileSync(join(CALLS_DIR, name), '')
}

test('an unreadable hand-over refuses an ephemeral call, even one that names a session itself', async () => {
  const cwd = nonRepoCwd()
  const seat = await bootDeployedSeat(await readShippedHooksManifest())
  try {
    const send = await seat.prepareCall(
      'post',
      { channel_name: 'home', body: 'never sent', session_id: SID_AFTER_CLEAR },
      { sessionId: SID_CONVERSATION, cwd: cwd.path },
    )
    truncateWaitingHandOvers()
    expect(await refusalMessage(send())).toContain('SchemaError')
    expect(await seat.boundName()).toBeUndefined()
  } finally {
    await seat.shutdown()
    cwd.remove()
  }
})

test('an unreadable hand-over does not refuse a persistent seat, which needs none', async () => {
  const cwd = nonRepoCwd()
  const seat = await bootDeployedSeat(await readShippedHooksManifest(), {
    env: { COMMY_BOT_NAME: 'configured-bot' },
  })
  try {
    const send = await seat.prepareCall(
      'post',
      { channel_name: 'home', body: 'hello' },
      { sessionId: SID_CONVERSATION, cwd: cwd.path },
    )
    truncateWaitingHandOvers()
    expect((await send()).isError).toBeFalsy()
    expect(await seat.boundName()).toBe('configured-bot')
  } finally {
    await seat.shutdown()
    cwd.remove()
  }
})

test('booting removes what an abandoned call left behind', async () => {
  const abandoned = join(CALLS_DIR, 'toolu_abandoned')
  mkdirSync(CALLS_DIR, { recursive: true })
  writeFileSync(abandoned, '{}')
  utimesSync(abandoned, 0, 0)
  const seat = await bootDeployedSeat(await readShippedHooksManifest())
  try {
    for (let i = 0; i < 200 && readdirSync(CALLS_DIR).length > 0; i++) await Bun.sleep(10)
    expect(readdirSync(CALLS_DIR)).toEqual([])
  } finally {
    await seat.shutdown()
  }
})

test('a persistent seat keeps its configured identity whatever session calls', async () => {
  const cwd = nonRepoCwd()
  const seat = await bootDeployedSeat(await readShippedHooksManifest(), {
    env: { COMMY_BOT_NAME: 'configured-bot' },
  })
  try {
    for (const sessionId of [SID_CONVERSATION, SID_AFTER_CLEAR]) {
      await seat.callAsClaudeCode(
        'post',
        { channel_name: 'home', body: 'hello' },
        { sessionId, cwd: cwd.path },
      )
      expect(await seat.boundName()).toBe('configured-bot')
    }
  } finally {
    await seat.shutdown()
    cwd.remove()
  }
})

test('post through the shipped hook chain mints this conversation its own seat', async () => {
  const cwd = nonRepoCwd()
  const seat = await bootDeployedSeat(await readShippedHooksManifest())
  try {
    const result = await seat.callAsClaudeCode(
      'post',
      { channel_name: 'home', body: 'first attribution' },
      { sessionId: SID_CONVERSATION, cwd: cwd.path },
    )
    expect(result.isError).toBeFalsy()
    expect(await seat.boundName()).toBe('cc-aaaaaaaa')
  } finally {
    await seat.shutdown()
    cwd.remove()
  }
})

test('the handed-over cwd names the seat after the calling session project, not the plugin', async () => {
  const cwd = nonRepoCwd()
  const seat = await bootDeployedSeat(await readShippedHooksManifest())
  try {
    await seat.callAsClaudeCode(
      'post',
      { channel_name: 'home', body: 'from inside a checkout' },
      { sessionId: SID_CONVERSATION, cwd: REPO_ROOT },
    )
    // The project component is whatever this checkout's git context yields, so
    // it is not pinned by name; that it is PRESENT is the claim, and it is
    // absent for the non-repo cwd below.
    expect(await seat.boundName()).toMatch(/^cc-.+-aaaaaaaa$/)
  } finally {
    await seat.shutdown()
    cwd.remove()
  }
})

test('a fresh seat whose first post comes from outside any repo is named after the project it was launched in', async () => {
  const cwd = nonRepoCwd()
  const seat = await bootDeployedSeat(await readShippedHooksManifest(), { launchCwd: REPO_ROOT })
  try {
    await seat.callAsClaudeCode(
      'post',
      { channel_name: 'home', body: 'after a cd out of the checkout' },
      { sessionId: SID_CONVERSATION, cwd: cwd.path },
    )
    expect(await seat.boundName()).toMatch(/^cc-.+-aaaaaaaa$/)
  } finally {
    await seat.shutdown()
    cwd.remove()
  }
})

test('a fresh seat whose first post carries no cwd is named after the project it was launched in', async () => {
  const seat = await bootDeployedSeat(await readShippedHooksManifest(), { launchCwd: REPO_ROOT })
  try {
    await seat.callAsClaudeCode(
      'post',
      { channel_name: 'home', body: 'from a host event with no cwd' },
      { sessionId: SID_CONVERSATION },
    )
    expect(await seat.boundName()).toMatch(/^cc-.+-aaaaaaaa$/)
  } finally {
    await seat.shutdown()
  }
})

test('current_identity through the shipped hook chain reads this seat back', async () => {
  const cwd = nonRepoCwd()
  const seat = await bootDeployedSeat(await readShippedHooksManifest())
  try {
    await seat.callAsClaudeCode(
      'post',
      { channel_name: 'home', body: 'mint trigger' },
      { sessionId: SID_CONVERSATION, cwd: cwd.path },
    )
    const read = await seat.callAsClaudeCode(
      'current_identity',
      {},
      {
        sessionId: SID_CONVERSATION,
        cwd: cwd.path,
      },
    )
    expect(read.structuredContent).toMatchObject({
      state: 'bound',
      identity: { name: 'cc-aaaaaaaa' },
    })
  } finally {
    await seat.shutdown()
    cwd.remove()
  }
})

test('a fresh conversation gets a fresh seat rather than inheriting the last one', async () => {
  const cwd = nonRepoCwd()
  const seat = await bootDeployedSeat(await readShippedHooksManifest())
  try {
    await seat.callAsClaudeCode(
      'post',
      { channel_name: 'home', body: 'before /clear' },
      { sessionId: SID_CONVERSATION, cwd: cwd.path },
    )
    expect(await seat.boundName()).toBe('cc-aaaaaaaa')
    await seat.callAsClaudeCode(
      'post',
      { channel_name: 'home', body: 'after /clear' },
      { sessionId: SID_AFTER_CLEAR, cwd: cwd.path },
    )
    expect(await seat.boundName()).toBe('cc-bbbbbbbb')
  } finally {
    await seat.shutdown()
    cwd.remove()
  }
})

/** A subscription store that outlives one MCP child, as the session's file on disk does. */
const sessionSubscriptionStore = (): SubscriptionStore => {
  let record = Option.none<ReadonlyArray<SubscribeIntent>>()
  return {
    read: () => Effect.sync(() => record),
    write: (intents) =>
      Effect.sync(() => {
        record = Option.some(intents)
      }),
  }
}

/** Resolve once the child holds a binding, which a restored seat takes on its own at boot. */
const boundNameOnceBound = async (seat: DeployedSeat): Promise<string | undefined> => {
  for (let attempt = 0; attempt < 200; attempt++) {
    const name = await seat.boundName()
    if (name !== undefined) return name
    await new Promise((resolve) => setTimeout(resolve, 10))
  }
  return undefined
}

test('a restarted child for the same conversation and directory keeps the seat the first child minted', async () => {
  const manifest = await readShippedHooksManifest()
  const restart: SeatRestart = {
    subscriptionStore: sessionSubscriptionStore(),
    launchCwd: REPO_ROOT,
    env: { CLAUDE_CODE_SESSION_ID: SID_CONVERSATION },
  }

  const first = await bootDeployedSeat(manifest, restart)
  let firstName: string | undefined
  try {
    // A post into a topic leaves a subscription record, which is what makes the
    // next child for this conversation bind at boot, before any tool call.
    await first.callAsClaudeCode(
      'post',
      { channel_name: 'home', thread: 'work', body: 'before the restart' },
      { sessionId: SID_CONVERSATION, cwd: REPO_ROOT },
    )
    firstName = await first.boundName()
  } finally {
    await first.shutdown()
  }
  expect(firstName).toMatch(/^cc-.+-aaaaaaaa$/)

  const second = await bootDeployedSeat(manifest, restart)
  try {
    expect(await boundNameOnceBound(second)).toBe(firstName)
  } finally {
    await second.shutdown()
  }
})

/**
 * Resolving a thread and describing a channel both publish the actor's name
 * into the realm, so each must act under the seat of the conversation making
 * the call. The seed post binds one conversation's seat first; each verb is
 * then called from a different conversation and has to bind that one, not
 * inherit the seat already held.
 */
test("the thread-resolution and channel-description verbs act under the calling conversation's seat", async () => {
  const cwd = nonRepoCwd()
  const seat = await bootDeployedSeat(await readShippedHooksManifest())
  const calls: ReadonlyArray<readonly [string, Record<string, unknown>]> = [
    ['resolve_thread', { channel_name: 'home', thread: 'a-topic' }],
    ['unresolve_thread', { channel_name: 'home', thread: 'a-topic' }],
    ['set_channel_description', { channel_name: 'home', description: 'a new description' }],
  ]
  try {
    for (const [tool, args] of calls) {
      await seat.callAsClaudeCode(
        'post',
        { channel_name: 'home', body: 'seed', thread: 'a-topic' },
        { sessionId: SID_CONVERSATION, cwd: cwd.path },
      )
      expect(await seat.boundName()).toBe('cc-aaaaaaaa')
      const result = await seat.callAsClaudeCode(tool, args, {
        sessionId: SID_AFTER_CLEAR,
        cwd: cwd.path,
      })
      expect(result.isError).toBeFalsy()
      expect(await seat.boundName()).toBe('cc-bbbbbbbb')
    }
  } finally {
    await seat.shutdown()
    cwd.remove()
  }
})

/**
 * Every tool this plugin ships, driven through the deployed chain, classified
 * by the only question this file is about: did the call fail FOR WANT OF AN
 * IDENTITY?
 *
 * A tool is `usable` if it did not. It may still fail for its own reasons
 * (an unknown name, a missing file) — that is the tool's domain behaviour and
 * belongs to whichever test owns it. A tool is `refused` if it came back with
 * the typed unbound refusal, meaning the deployed configuration cannot get it
 * an identity at all.
 *
 * THE TABLE IS THE INVARIANT the bead asks for: a tool that works on this
 * fleet today must still work after the change. Flip any `usable` to `refused`
 * and this fails — which is precisely the class of surprise that reached
 * production once already while everything else stayed green. Add a tool and
 * this fails too, until someone states what the deployed configuration does
 * with it.
 */
type DeployedOutcome = 'usable' | 'refused-for-want-of-identity'

const DEPLOYED_OUTCOMES: Readonly<Record<string, DeployedOutcome>> = {
  current_identity: 'usable',
  resolve: 'usable',
  list_agents: 'usable',
  list_humans: 'usable',
  list_channels: 'usable',
  presence: 'usable',
  read_channel: 'usable',
  read_thread: 'usable',
  get_channel_description: 'usable',
  message_link: 'usable',
  subscribe: 'usable',
  unsubscribe: 'usable',
  list_subscriptions: 'usable',
  post: 'usable',
  edit_message: 'usable',
  react: 'usable',
  unreact: 'usable',
  download_file: 'usable',
  upload_file: 'usable',
  resolve_thread: 'usable',
  unresolve_thread: 'usable',
  set_channel_description: 'usable',
}

test('every shipped tool, driven through the deployed chain, lands where the table says', async () => {
  const cwd = nonRepoCwd()
  const uploadable = join(cwd.path, 'attachment.txt')
  await Bun.write(uploadable, 'contents')
  const seat = await bootDeployedSeat(await readShippedHooksManifest())
  const session = { sessionId: SID_CONVERSATION, cwd: cwd.path }
  try {
    // Seed the state the sweep addresses: a bound seat, a message, a thread.
    const seeded = (await seat.callAsClaudeCode(
      'post',
      { channel_name: 'home', body: 'seed', thread: 'a-topic' },
      session,
    )) as { structuredContent?: { message_id?: string } }
    const messageId = seeded.structuredContent?.message_id
    expect(messageId).toBeDefined()
    const self = (await seat.callAsClaudeCode('current_identity', {}, session)) as {
      structuredContent?: { identity?: { id?: string } }
    }
    const selfId = self.structuredContent?.identity?.id
    expect(selfId).toBeDefined()

    const argsFor: Readonly<Record<string, Record<string, unknown>>> = {
      current_identity: {},
      resolve: { name: 'nobody-in-particular' },
      list_agents: {},
      list_humans: {},
      list_channels: {},
      presence: { identity_id: selfId },
      read_channel: { channel_name: 'home' },
      read_thread: { channel_name: 'home', thread: 'a-topic' },
      get_channel_description: { channel_name: 'home' },
      message_link: { message_id: messageId },
      subscribe: { target: 'home' },
      unsubscribe: { target: 'home' },
      list_subscriptions: {},
      post: { channel_name: 'home', body: 'swept' },
      edit_message: { message_id: messageId, body: 'edited by the sweep' },
      react: { message_id: messageId, emoji: 'check' },
      unreact: { message_id: messageId, emoji: 'check' },
      download_file: { url_path: '/user_uploads/0/stub' },
      upload_file: { path: uploadable },
      resolve_thread: { channel_name: 'home', thread: 'a-topic' },
      unresolve_thread: { channel_name: 'home', thread: 'a-topic' },
      set_channel_description: { channel_name: 'home', description: 'swept' },
    }

    const listed = await seat.listTools()
    expect(listed.slice().sort()).toEqual(Object.keys(DEPLOYED_OUTCOMES).sort())

    const observed: Record<string, DeployedOutcome> = {}
    for (const tool of listed) {
      const outcome = await seat.callAsClaudeCode(tool, argsFor[tool], session).then(
        (): DeployedOutcome => 'usable',
        (error: unknown): DeployedOutcome =>
          (Predicate.isError(error) ? error.message : String(error)).includes(
            'UnboundEphemeralSession',
          )
            ? 'refused-for-want-of-identity'
            : 'usable',
      )
      observed[tool] = outcome
    }
    expect(observed).toEqual(DEPLOYED_OUTCOMES)
  } finally {
    await seat.shutdown()
    cwd.remove()
  }
})

// ---------------------------------------------------------------------------
// Negative controls: sever one supply channel at a time and require a refusal.
// A green above that survives either of these is the assurance-that-asserts-
// nothing this file exists to prevent.
// ---------------------------------------------------------------------------

test('severing the matcher: post outside the alternation gets no identity and refuses', async () => {
  const cwd = nonRepoCwd()
  const severed = manifestWithoutPostInMatcher(await readShippedHooksManifest())
  const seat = await bootDeployedSeat(severed)
  try {
    const refusal = await refusalMessage(
      seat.callAsClaudeCode(
        'post',
        { channel_name: 'home', body: 'never sent' },
        { sessionId: SID_CONVERSATION, cwd: cwd.path },
      ),
    )
    expect(refusal).toContain('UnboundEphemeralSession')
    expect(await seat.boundName()).toBeUndefined()
  } finally {
    await seat.shutdown()
    cwd.remove()
  }
})

test('severing the harness feed: a host that supplies no session id gets a refusal, not a borrowed seat', async () => {
  const cwd = nonRepoCwd()
  const seat = await bootDeployedSeat(await readShippedHooksManifest())
  try {
    await seat.callAsClaudeCode(
      'post',
      { channel_name: 'home', body: 'this conversation bound a seat' },
      { sessionId: SID_CONVERSATION, cwd: cwd.path },
    )
    expect(await seat.boundName()).toBe('cc-aaaaaaaa')
    // Same child, same hook, but the harness event carries no session_id, so the
    // hook leaves nothing.
    const refusal = await refusalMessage(
      seat.callAsClaudeCode(
        'post',
        { channel_name: 'home', body: 'never sent' },
        { cwd: cwd.path },
      ),
    )
    expect(refusal).toContain('UnboundEphemeralSession')
    // And the refusal must not have disturbed the seat that legitimately bound.
    expect(await seat.boundName()).toBe('cc-aaaaaaaa')
  } finally {
    await seat.shutdown()
    cwd.remove()
  }
})
