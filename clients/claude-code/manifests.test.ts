import { expect, test } from 'bun:test'

import { PLUGIN_VERSION } from '@commy/mcp/mcp-server'
import { RELEASE_VERSION_SHAPE } from '../../scripts/release-detection.ts'
import { PLUGIN_SERVER_BUNDLE } from '../../scripts/server-bundle.ts'
import pluginManifest from './.claude-plugin/plugin.json'
import packageManifest from './package.json'

/**
 * Five sites, one truth. `.claude-plugin/plugin.json` is what Claude
 * Code reads for plugin discovery; the plugin's `package.json` is the
 * Node artefact bun consumes for installs and scripts; the `mcp`
 * package's `package.json` is the universal MCP server's published
 * version; `mcp-server.ts` exports `PLUGIN_VERSION` for the MCP
 * `initialize` handshake; the server bundle the plugin carries reports
 * `PLUGIN_VERSION` as it was built, so the plugin and the server it
 * starts move as one artefact. When any drifts, `claude plugin update`
 * or MCP clients see a stale version.
 *
 * Enforce parity at the unit-test bar so a partial bump can't silently
 * land again. The plugin lives in `clients/claude-code`; the `mcp`
 * package.json is across the workspace boundary, read via the same
 * `Bun.resolveSync` resolution the codebase already uses (mirrors
 * hooks-manifest.test.ts). The bundle is rebuilt by `bun run build`,
 * never hand-edited — see `docs/releasing.md` for the worker release
 * flow that drives all five.
 */

const BUNDLED_VERSION = /\bPLUGIN_VERSION = "([^"]+)"/
const bundledVersion = BUNDLED_VERSION.exec(
  await Bun.file(new URL(`../../${PLUGIN_SERVER_BUNDLE}`, import.meta.url)).text(),
)?.[1]

const mcpPackageManifest = (await Bun.file(
  Bun.resolveSync('@commy/mcp/package.json', import.meta.dir),
).json()) as { readonly version: string }

test('plugin.json and the plugin package.json declare the same version', () => {
  expect(pluginManifest.version).toBe(packageManifest.version)
})

test('the mcp package.json version matches plugin.json', () => {
  expect(mcpPackageManifest.version).toBe(pluginManifest.version)
})

test('mcp-server.ts PLUGIN_VERSION matches plugin.json', () => {
  expect(PLUGIN_VERSION).toBe(pluginManifest.version)
})

test('the server bundle the plugin carries reports the plugin.json version', () => {
  expect(bundledVersion).toBe(pluginManifest.version)
})

test('plugin.json version matches the release version shape', () => {
  expect(pluginManifest.version).toMatch(RELEASE_VERSION_SHAPE)
})

test('plugin package.json version matches the release version shape', () => {
  expect(packageManifest.version).toMatch(RELEASE_VERSION_SHAPE)
})

test('mcp package.json version matches the release version shape', () => {
  expect(mcpPackageManifest.version).toMatch(RELEASE_VERSION_SHAPE)
})

test('mcp-server.ts PLUGIN_VERSION matches the release version shape', () => {
  expect(PLUGIN_VERSION).toMatch(RELEASE_VERSION_SHAPE)
})
