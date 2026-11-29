import { expect, test } from 'bun:test'

import pluginManifest from './.claude-plugin/plugin.json'
import mcpConfig from './.mcp.json'

/**
 * The plugin starts its stdio MCP server with node, from the bundle it carries
 * at `bundle/server.js`. Nothing is fetched when a session starts, no npm
 * launcher stays alive beside the server, and the consumer needs node alone.
 * `bundle.test.ts` holds the committed bundle to what the source builds.
 *
 * The server must be claude's child with claude's pipe as its stdin so it
 * exits when claude disconnects. The runtime proof that the server exits on
 * that pipe's EOF lives in `packages/mcp/disconnect-exit.test.ts`.
 */

const commyServer = mcpConfig.mcpServers['commy']
const configText = JSON.stringify(mcpConfig)

test('the launcher runs the bundle the plugin carries under node', () => {
  expect(commyServer.command).toBe('node')
  expect(commyServer.args).toEqual([`\${CLAUDE_PLUGIN_ROOT}/bundle/server.js`])
  expect(configText).not.toContain('npx')
  expect(configText).not.toMatch(/\bbun\b/)
  expect(configText).not.toContain('nix')
})

test('the server is launched from the plugin root, which it reads as its launch directory', () => {
  expect(commyServer.cwd).toBe('${CLAUDE_PLUGIN_ROOT}')
})

test('the realm credentials and subscription env are threaded through', () => {
  expect(Object.keys(commyServer.env)).toEqual([
    'ZULIP_SITE',
    'ZULIP_MINTER_EMAIL',
    'ZULIP_MINTER_API_KEY',
    'COMMY_SUBSCRIBE_USER_CONFIG',
    'COMMY_CATCHUP_WINDOW_SECONDS_USER_CONFIG',
  ])
})

/**
 * This file is static JSON, so every `${user_config.KEY}` it declares is
 * substituted and written into the child environment whether or not the
 * operator supplied that key — there is no way to omit a key conditionally.
 * An unsupplied optional field therefore lands as an EMPTY STRING (measured on
 * two independent hosts; empty, not the unsubstituted literal), and an empty
 * string written to a name commy also reads from the ambient environment
 * OVERRIDES whatever the operator set by other means — a systemd unit, a pane
 * env, a nix module — rather than deferring to it. That silently disabled
 * config-driven subscription for every operator who supplied COMMY_SUBSCRIBE
 * any way but the plugin's own, and nothing failed: the seat came up deaf.
 *
 * The invariant that makes it impossible by construction is that the manifest
 * writes substitutions into its own key space, never into a bare `COMMY_*`
 * name that `bootstrap.ts` reads. `optionalUserConfig` reads the suffixed key
 * first and falls back to the bare one, so the two supply paths compose rather
 * than collide. The required `ZULIP_*` keys are exempt, because an empty value
 * fails the boot loudly rather than hiding.
 */
const USER_CONFIG_SUBSTITUTION = /^\$\{user_config\.([A-Za-z0-9_]+)\}$/

const suppliedKeyFor = (envValue: string): string | undefined =>
  USER_CONFIG_SUBSTITUTION.exec(envValue)?.[1]

test('no user_config substitution is written to a bare COMMY_* name the server also reads', () => {
  for (const [envKey, envValue] of Object.entries(commyServer.env)) {
    const suppliedKey = suppliedKeyFor(envValue)
    if (suppliedKey === undefined || !envKey.startsWith('COMMY_')) continue
    expect(envKey).toBe(`${suppliedKey}_USER_CONFIG`)
  }
})

test('every optional user_config field the plugin declares is threaded through the launcher', () => {
  const substituted = Object.values(commyServer.env)
    .map(suppliedKeyFor)
    .filter((key): key is string => key !== undefined)
  const optionalFields = Object.entries(pluginManifest.userConfig)
    .filter(([, field]) => (field as { readonly required?: boolean }).required !== true)
    .map(([key]) => key)
  for (const key of optionalFields) {
    expect(substituted).toContain(key)
  }
})
