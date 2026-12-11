import { beforeAll, describe, expect, it } from 'bun:test'
import { readFileSync } from 'node:fs'
import { join } from 'node:path'

// The audit workflow runs as a sandbox-wrapped function body, so it has no import seam. We exercise
// the REAL source by extracting the docsInstruction declaration between its marker comments and
// evaluating it with a stand-in DOCS_CLONE.
const WORKFLOW_PATH = join(
  import.meta.dir,
  '..',
  '.claude',
  'skills',
  'effect-native-audit',
  'effect-native-audit.workflow.js',
)

const DOCS_CLONE = '/docs-clone/v4'

let docsInstruction: (docs: string | readonly string[] | null) => string

beforeAll(() => {
  const source = readFileSync(WORKFLOW_PATH, 'utf8')
  const begin = '// --- docsInstruction:'
  const end = '// --- end docsInstruction ---'
  const start = source.indexOf(begin)
  const stop = source.indexOf(end)
  if (start === -1 || stop === -1) {
    throw new Error('docsInstruction marker comments not found in the workflow source')
  }
  docsInstruction = new Function(
    `const DOCS_CLONE = '${DOCS_CLONE}'\n${source.slice(start, stop)}\nreturn docsInstruction`,
  )() as typeof docsInstruction
})

describe('docsInstruction', () => {
  it('grounds an API-reference-only domain in the source when it has no docs', () => {
    const text = docsInstruction(null)

    expect(text).toContain('API-reference only')
    expect(text).not.toContain(DOCS_CLONE)
  })

  it('points at one page in the clone and on the site for a single slug', () => {
    const text = docsInstruction('concurrency/fibers')

    expect(text).toContain(`${DOCS_CLONE}/concurrency/fibers`)
    expect(text).toContain('https://effect.website/docs/v4/concurrency/fibers')
  })

  it('points at every page in the clone and on the site for a list of slugs', () => {
    const text = docsInstruction(['concurrency/queue', 'concurrency/pubsub'])

    for (const slug of ['concurrency/queue', 'concurrency/pubsub']) {
      expect(text).toContain(`${DOCS_CLONE}/${slug}`)
      expect(text).toContain(`https://effect.website/docs/v4/${slug}`)
    }
  })
})
