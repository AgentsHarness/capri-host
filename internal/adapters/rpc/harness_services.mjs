import { createRequire } from 'node:module'
import { pathToFileURL } from 'node:url'

export function scoped(ctx, agent, name) {
  return ctx.get('agentPresets')?.serviceFor(agent, name) ?? ctx.get(name)
}

export function service(ctx, name) {
  const provider = ctx.get(name)
  if (!provider) throw new Error('当前 DSH 配置未加载服务 ' + name)
  return provider
}

// The selection can change after creation. The projection applies the
// agent-preset/selected events on top of the original header.
export async function recordedPreset(ctx, id) {
  const agent = ctx.agents.get(id)
  if (agent) return service(ctx, 'agentPresets').presetForSession(agent.session)
  const observation = await service(ctx, 'sessionQuery').observeSession(id)
  try {
    if (!observation.projections) throw new Error('无法确认会话所使用的预设')
    return observation.projections.values.agentPreset ?? observation.header.agentPreset
  } finally { observation[Symbol.dispose]() }
}

export function required(value, label) {
  if (typeof value !== 'string' || !value.trim()) throw new Error('缺少' + label)
  return value.trim()
}

// Never let an untrusted data object become a Cordis expression or a
// prototype mutation when ConfigEditor serializes a settings path.
export function dataOnly(value) {
  if (typeof value === 'string' && ['__proto__', '__jsExpr', 'prototype', 'constructor'].includes(value)) throw new Error('不支持的配置键')
  if (!value || typeof value !== 'object') return
  for (const [key, item] of Object.entries(value)) {
    dataOnly(key)
    dataOnly(item)
  }
}

export function page(rows, input) {
  const offset = input.offset ?? 0
  const limit = input.limit ?? 40
  if (!Number.isSafeInteger(offset) || offset < 0 || !Number.isSafeInteger(limit) || limit < 1 || limit > 100) throw new Error('分页参数无效')
  return { total: rows.length, offset, items: rows.slice(offset, offset + limit) }
}

export function record(value, label = '参数') {
  if (!value || typeof value !== 'object' || Array.isArray(value)) throw new Error(label + '应为 JSON 对象')
  return value
}

// Optional services are loaded from the selected installation, once per
// process. None of these module names or entry points come from the caller.
const mounts = new Map()
export async function moduleFor(ctx, pkg) {
  const resolve = createRequire(ctx.profileContext.installAnchor).resolve
  return import(pathToFileURL(resolve('@deepseek-ai/' + pkg)))
}

export async function mount(ctx, pkg, config = {}) {
  if (!mounts.has(pkg)) {
    const init = (async () => {
      const mod = await moduleFor(ctx, pkg)
      const fiber = ctx.plugin(mod.default ?? mod, config)
      try { await fiber.await() } catch (error) { await fiber.dispose(); throw error }
      return fiber
    })()
    mounts.set(pkg, init)
    init.catch(() => mounts.delete(pkg))
  }
  return mounts.get(pkg)
}

export function isAccount(name) {
  const words = String(name ?? '').replace(/([a-z0-9])([A-Z])/g, '$1-$2')
  return /(?:^|[^a-z0-9])(?:accounts?|billing|balances?|quotas?|credits?|rate[-_ ]?limits?|usage|payments?|subscriptions?)(?:$|[^a-z0-9])/i.test(words)
}
