import { createRequire } from 'node:module'
import { dirname, join } from 'node:path'
import { pathToFileURL } from 'node:url'
import { moduleFor, service } from './harness_services.mjs'

export const presetModule = '@deepseek-ai/dsh-agent-preset'
let webDefault

export function defaultPreset(registry) {
  return registry.defaultId ?? webDefault
}

export async function presetRoster(registry) {
  const { presets } = await registry.remoteExportList()
  const selected = defaultPreset(registry)
  return presets.map(row => ({ ...row, isDefault: row.id === selected }))
}

export async function loadWebPresets(ctx) {
  const { installAnchor, patchPath, home } = ctx.profileContext
  const require = createRequire(installAnchor)
  const manifest = require.resolve('@deepseek-ai/dsh-web-app/package.json')
  const boot = await moduleFor(ctx, 'dsh-app-boot')
  const { EntryTree } = await moduleFor(ctx, 'cordis-plugin-loader')
  const files = boot.bundlePatchPaths(dirname(manifest), require(manifest).dsh.bundle)
  const patches = files.flatMap(file => boot.loadOverlayPatches('dsh', file))
  webDefault = patches.find(patch => patch.id === 'agent-preset-registry')?.config?.default
  const overrides = [patchPath, join(home, 'cordis.patch.yml')]
    .flatMap(file => boot.loadOptionalPatches('dsh', file) ?? [])
    .filter(patch => patch.id && !patch.insert)
  const existing = new Set([...ctx.loader.entries()].filter(row => row.options.name === presetModule)
    .map(row => row.options.config?.id))
  const entries = boot.composeEntries([patches, overrides]).filter(row =>
    row.name === presetModule && !existing.has(row.config.id))
  const baseUrl = pathToFileURL(manifest).href
  const tree = new EntryTree(ctx.extend({ baseUrl }))
  ctx.effect(() => () => tree.root.stop())
  await tree.root.update(boot.prepareProfileEntries(ctx, entries, baseUrl))
  await tree.await()
}

export async function agentPresetOptions(registry) {
  const { presets } = await registry.remoteExportList()
  const planning = new Set(registry.inspectCompositions()
    .filter(row => row.modules.some(plugin => plugin.moduleName === '@deepseek-ai/dsh-plan-mode'))
    .map(row => row.id))
  return presets.filter(row => !row.broken).map(({ id, name, description }) => ({
    id, name, description, supportsPlan: planning.has(id),
  }))
}

export function acpPresetContext(ctx, requested) {
  const registry = service(ctx, 'agentPresets')
  const setup = options => async (scope, agent) => {
    const commit = await options.setup?.(scope, agent)
    await registry.mount(scope, registry.presetForSession(agent.session) ?? defaultPreset(registry))
    return commit
  }
  return ctx.extend({
    agents: {
      get: id => ctx.agents.get(id),
      async create(options) {
        const preset = await registry.resolve(requested() ?? defaultPreset(registry))
        if (preset.broken) throw new Error(preset.broken)
        return ctx.agents.create({ ...options, meta: { ...options.meta, agentPreset: preset.id }, setup: setup(options) })
      },
      resume: options => ctx.agents.resume({ ...options, setup: setup(options) }),
    },
  })
}
