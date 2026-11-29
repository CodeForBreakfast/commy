import { expect, test } from 'bun:test'
import { mkdtempSync, readFileSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { buildServerBundle, PLUGIN_SERVER_BUNDLE } from '../../scripts/server-bundle.ts'

// A marketplace installs the plugin from a git ref, so the server the plugin
// starts has to be committed in the tree at that ref. These tests hold the
// committed copy to what the source and the lock build, and prove node runs it.

const REPO_ROOT = join(import.meta.dir, '..', '..')
const committedBundle = join(REPO_ROOT, PLUGIN_SERVER_BUNDLE)

test('the committed server bundle is what the source and the lock build', () => {
  const dir = mkdtempSync(join(tmpdir(), 'commy-bundle-'))
  try {
    const rebuilt = join(dir, 'server.js')
    buildServerBundle(REPO_ROOT, rebuilt)

    const fresh = readFileSync(rebuilt, 'utf8') === readFileSync(committedBundle, 'utf8')
    expect(
      fresh,
      `${PLUGIN_SERVER_BUNDLE} is not what the source and bun.lock build. Run 'bun run build' and commit the bundle it writes.`,
    ).toBe(true)
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})

test('node runs the committed bundle through to env validation', () => {
  // With no ZULIP_* env the server loads its whole module graph and then fails
  // at env validation, which proves node ran the bundle into domain logic.
  const run = Bun.spawnSync(['node', committedBundle], {
    env: { PATH: process.env['PATH'] ?? '' },
    stdin: Buffer.from(''),
    stdout: 'pipe',
    stderr: 'pipe',
  })
  const output = run.stdout.toString() + run.stderr.toString()
  expect(run.exitCode).not.toBe(0)
  expect(output).toContain('EnvConfigError')
  expect(output).toContain('ZULIP_SITE')
  // The plugin's package.json declares `type: module`, so node reads the
  // bundle as ESM without reparsing it.
  expect(run.stderr.toString()).not.toContain('MODULE_TYPELESS_PACKAGE_JSON')
})
