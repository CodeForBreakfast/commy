import { execFileSync } from 'node:child_process'
import { readFileSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'

// Where the plugin carries its server, relative to the repo root. The plugin's
// .mcp.json starts this file with node, and the npm package publishes it.
export const PLUGIN_SERVER_BUNDLE = join('clients', 'claude-code', 'bundle', 'server.js')

// A node shebang lets the npm package run the bundle as its bin.
const NODE_SHEBANG = '#!/usr/bin/env node\n'

// Bundle the MCP server for node, with every dependency inlined, at outfile.
// bun is the build tool here, not a runtime the consumer needs.
export function buildServerBundle(repoRoot: string, outfile: string): void {
  execFileSync(
    process.execPath,
    [
      'build',
      join(repoRoot, 'packages', 'mcp', 'server.ts'),
      '--target=node',
      '--outfile',
      outfile,
    ],
    { cwd: repoRoot, stdio: ['ignore', 'ignore', 'inherit'] },
  )
  const bundled = readFileSync(outfile, 'utf8')
  if (!bundled.startsWith('#!')) {
    writeFileSync(outfile, NODE_SHEBANG + bundled)
  }
}

if (import.meta.main) {
  const repoRoot = join(import.meta.dir, '..')
  buildServerBundle(repoRoot, join(repoRoot, PLUGIN_SERVER_BUNDLE))
  console.error(`server-bundle: wrote ${PLUGIN_SERVER_BUNDLE}`)
}
