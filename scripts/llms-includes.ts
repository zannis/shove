import { readdirSync, readFileSync, writeFileSync } from 'node:fs'
import { createRequire } from 'node:module'
import { dirname, resolve } from 'node:path'
import { pathToFileURL } from 'node:url'
import type { Config } from 'vocs'

type UserConfig = NonNullable<Config['vite']>
type Plugin = Extract<NonNullable<UserConfig['plugins']>[number], { name: string }>

// vocs' llms plugin copies `// [!include ~/file:region]` lines verbatim into
// llms-full.txt and the per-page .md files; only the HTML pipeline resolves
// them. Reuse vocs' own resolver so both outputs carry the same code.
// The resolver is not in vocs' package exports, so it is loaded by path.
// Paths resolve from the cwd, as vocs resolves rootDir; its config loader rejects import.meta.url.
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

export function llmsIncludes({ rootDir }: { rootDir: string }): Plugin {
  let outDir = ''
  return {
    name: 'shove:llms-includes',
    apply: 'build',
    configResolved(config) {
      outDir = resolve(config.root, config.build.outDir)
    },
    async closeBundle() {
      // vocs runs several vite builds; only the client build's outDir holds llms output.
      if (!readdirSync(outDir).includes('llms.txt')) return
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
        if (resolved.includes('// [!include'))
          throw new Error(`unresolved [!include] left in ${file}`)
        writeFileSync(file, `${resolved}\n`)
      }
    },
  }
}
