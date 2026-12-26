import { expect, test } from 'bun:test'
import { mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

// The PreToolUse hook ships as a node-runnable bundle so the
// plugin's only prereq is node on PATH — the bundled `.js` drops the
// reliance on node's native TS type-stripping (node ≥23.6) that running the
// raw `.ts` would require. These tests prove the bundle builds and behaves
// identically to the source under node, with no bun-runtime surface.

const REPO_ROOT = join(import.meta.dir, '..', '..', '..')
const HOOK_ENTRY = join('clients', 'claude-code', 'hooks', 'hand-over-call.ts')

interface BuildResult {
  readonly dir: string
  readonly outfile: string
  readonly exitCode: number | null
  readonly stderr: string
}

const buildToTmp = (entry: string): BuildResult => {
  const dir = mkdtempSync(join(tmpdir(), 'commy-hook-bundle-'))
  writeFileSync(join(dir, 'package.json'), JSON.stringify({ type: 'module' }))
  const outfile = join(dir, 'bundle.js')
  const proc = Bun.spawnSync(['bun', 'build', entry, '--target=node', '--outfile', outfile], {
    cwd: REPO_ROOT,
    stdout: 'pipe',
    stderr: 'pipe',
  })
  return { dir, outfile, exitCode: proc.exitCode, stderr: proc.stderr.toString() }
}

interface NodeRun {
  readonly stdout: string
  readonly stderr: string
  readonly exitCode: number | null
}

const runUnderNode = (file: string, stdin: string, stateHome: string): NodeRun => {
  const proc = Bun.spawnSync(['node', file], {
    env: { PATH: process.env['PATH'] ?? '', XDG_STATE_HOME: stateHome },
    stdin: Buffer.from(stdin),
    stdout: 'pipe',
    stderr: 'pipe',
  })
  return {
    stdout: proc.stdout.toString(),
    stderr: proc.stderr.toString(),
    exitCode: proc.exitCode,
  }
}

test('build script bundles the hook for node', () => {
  const pkg = JSON.parse(readFileSync(join(REPO_ROOT, 'package.json'), 'utf8')) as {
    scripts?: Record<string, string>
  }
  expect(pkg.scripts?.['build']).toContain('clients/claude-code/hooks/hand-over-call.ts')
})

test('the hook bundle builds with no bun runtime surface', () => {
  const { dir, outfile, exitCode, stderr } = buildToTmp(HOOK_ENTRY)
  try {
    expect(stderr).not.toContain('error')
    expect(exitCode).toBe(0)
    const bundle = readFileSync(outfile, 'utf8')
    expect(bundle).not.toMatch(/from\s*["']bun["']/)
    expect(bundle).not.toContain('Bun.stdin')
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})

test('the hook bundle hands the session over under node', () => {
  const { dir, outfile } = buildToTmp(HOOK_ENTRY)
  const stateHome = join(dir, 'state')
  try {
    const run = runUnderNode(
      outfile,
      JSON.stringify({ session_id: 'sess-abcdef', cwd: '/home/x/proj', tool_use_id: 'toolu_a' }),
      stateHome,
    )
    expect(run).toEqual({ exitCode: 0, stdout: '', stderr: '' })
    expect(readdirSync(join(stateHome, 'commy', 'calls'))).toEqual(['toolu_a'])
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})
