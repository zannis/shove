import { readdirSync, readFileSync, writeFileSync } from 'node:fs'
import { createRequire } from 'node:module'
import { dirname, resolve } from 'node:path'
import { pathToFileURL } from 'node:url'
import type { Config } from 'vocs'

type UserConfig = NonNullable<Config['vite']>
type Plugin = Extract<NonNullable<UserConfig['plugins']>[number], { name: string }>

// Paths resolve from the cwd, as vocs resolves rootDir; its config loader rejects import.meta.url.

// vocs' llms plugin copies `// [!include ~/file:region]` lines verbatim into
// llms-full.txt and the per-page .md files; only the HTML pipeline resolves
// them. Reuse vocs' own resolver so both outputs carry the same code.
// The resolver is not in vocs' package exports, so it is loaded by path.
async function loadProcessIncludes(): Promise<
  (args: { code: string; getSource: (fileName: string) => string | undefined }) => string
> {
  const vocsEntry = createRequire(resolve('package.json')).resolve('vocs')
  const resolver = resolve(dirname(vocsEntry), 'vite/plugins/shiki/transformerNotationInclude.js')
  const mod = await import(pathToFileURL(resolver).href)
  if (typeof mod.processIncludes !== 'function')
    throw new Error(`vocs no longer exports processIncludes from ${resolver}`)
  return mod.processIncludes
}

function markdownOutputs(outDir: string): string[] {
  const files = readdirSync(outDir, { recursive: true, encoding: 'utf-8' })
    .filter((f) => f.endsWith('.md'))
    .map((f) => resolve(outDir, f))
  return [resolve(outDir, 'llms-full.txt'), ...files]
}

async function resolveIncludes(outDir: string, rootDir: string) {
  const processIncludes = await loadProcessIncludes()
  const root = resolve(rootDir)
  const getSource = (fileName: string) => {
    if (!fileName.startsWith('~')) return undefined
    return readFileSync(resolve(root, fileName.replace('~', '.')), 'utf-8').replace(/\n$/, '')
  }
  for (const file of markdownOutputs(outDir)) {
    const code = readFileSync(file, 'utf-8')
    if (!code.includes('// [!include')) continue
    const resolved = processIncludes({ code, getSource })
    if (resolved.includes('// [!include')) throw new Error(`unresolved [!include] left in ${file}`)
    writeFileSync(file, `${resolved}\n`)
  }
}

type Page = { route: string; title: string; description: string }

// Section order follows the sidebar; a page goes in the first section it matches.
// "Optional" is the llms.txt convention for links an agent may skip.
const SECTIONS: { heading: string; matches: (route: string) => boolean }[] = [
  { heading: 'Start here', matches: (r) => ['/getting-started', '/when-to-use', '/backends/choosing', '/reference'].includes(r) },
  { heading: 'Backends', matches: (r) => /^\/backends\/[^/]+$/.test(r) },
  { heading: 'Concepts', matches: (r) => r.startsWith('/concepts/') },
  { heading: 'Guides', matches: (r) => r.startsWith('/guides/') },
  { heading: 'Operations', matches: (r) => r.startsWith('/ops/') },
  { heading: 'Optional', matches: (r) => r.includes('/examples/') },
]

const ORDER = [
  '/getting-started',
  '/when-to-use',
  '/backends/choosing',
  '/reference',
  '/backends/rabbitmq',
  '/backends/sqs',
  '/backends/nats',
  '/backends/nats-core',
  '/backends/kafka',
  '/backends/redis',
  '/backends/inmemory',
  '/concepts/topics',
  '/concepts/codecs',
  '/concepts/outcomes',
  '/concepts/handlers',
  '/concepts/broadcast',
  '/concepts/broker',
]

function frontmatterField(src: string, key: string): string | undefined {
  const fm = src.startsWith('---\n') ? src.slice(4, src.indexOf('\n---\n', 4)) : ''
  const line = fm.split('\n').find((l) => l.startsWith(`${key}: `))
  return line ? JSON.parse(line.slice(key.length + 2)) : undefined
}

function readPages(pagesDir: string): Page[] {
  return readdirSync(pagesDir, { recursive: true, encoding: 'utf-8' })
    .filter((f) => /\.mdx?$/.test(f))
    .map((f) => {
      const src = readFileSync(resolve(pagesDir, f), 'utf-8')
      const route = `/${f.replace(/\.mdx?$/, '')}`.replace(/\/?index$/, '')
      const h1 = src.match(/^# (.+)$/m)?.[1]?.replace(/\\(.)/g, '$1')
      const title = frontmatterField(src, 'title') ?? h1
      const description = frontmatterField(src, 'description')
      if (!title || !description) throw new Error(`${f}: needs a title (or H1) and a description`)
      return { route, title, description }
    })
    .filter((p) => p.route !== '')
}

function rank(route: string): number {
  const i = ORDER.indexOf(route)
  return i === -1 ? ORDER.length : i
}

function buildLlmsTxt({ siteUrl, title, summary, intro, pages }: {
  siteUrl: string
  title: string
  summary: string
  intro: string
  pages: Page[]
}): string {
  const out = [`# ${title}`, '', `> ${summary}`, '', intro.trim(), '']
  const placed = new Set<string>()
  for (const { heading, matches } of SECTIONS) {
    const section = pages
      .filter((p) => matches(p.route) && !placed.has(p.route))
      .sort((a, b) => rank(a.route) - rank(b.route) || a.route.localeCompare(b.route))
    if (section.length === 0) continue
    out.push(`## ${heading}`, '')
    for (const p of section) {
      out.push(`- [${p.title}](${siteUrl}${p.route}.md): ${p.description}`)
      placed.add(p.route)
    }
    out.push('')
  }
  const unplaced = pages.filter((p) => !placed.has(p.route)).map((p) => p.route)
  if (unplaced.length) throw new Error(`llms.txt has no section for: ${unplaced.join(', ')}`)
  return out.join('\n')
}

export function llms({ rootDir, siteUrl, title, summary }: {
  rootDir: string
  siteUrl: string
  title: string
  summary: string
}): Plugin {
  let outDir = ''
  return {
    name: 'shove:llms',
    apply: 'build',
    configResolved(config) {
      outDir = resolve(config.root, config.build.outDir)
    },
    async closeBundle() {
      // vocs runs several vite builds; only the client build's outDir holds llms output.
      if (!readdirSync(outDir).includes('llms.txt')) return
      await resolveIncludes(outDir, rootDir)
      // Replaces vocs' llms.txt, whose entries are each page's whole first paragraph.
      const llmsTxt = buildLlmsTxt({
        siteUrl,
        title,
        summary,
        intro: readFileSync(resolve(rootDir, 'llms-intro.md'), 'utf-8'),
        pages: readPages(resolve(rootDir, 'pages')),
      })
      writeFileSync(resolve(outDir, 'llms.txt'), llmsTxt)
    },
  }
}
