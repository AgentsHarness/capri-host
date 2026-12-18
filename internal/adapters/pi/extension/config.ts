import { createRequire } from 'node:module'
import { lstat, mkdir, readFile, rename, rm, writeFile } from 'node:fs/promises'
import { dirname, join } from 'node:path'
import { randomUUID } from 'node:crypto'
import { getPackageDir } from '@earendil-works/pi-coding-agent'
import { isAccount, record, required } from './tools'

// Pi CLI instances share the same configuration. Stage validated edits beside
// the original and check for concurrent edits before publishing them.
export async function changeJson(path, update, validate?, decode = JSON.parse) {
  const lockfile = createRequire(join(getPackageDir(), 'package.json'))('proper-lockfile')
  await mkdir(dirname(path), { recursive: true })
  const unlock = await lockfile.lock(path, { realpath: false, retries: { retries: 4, minTimeout: 100 } })
  const temporary = path + '.' + randomUUID() + '.tmp'
  const read = async () => {
    try {
      const info = await lstat(path)
      if (!info.isFile() || info.size > 5 * 1024 * 1024) throw new Error('配置文件过大或不是普通文件')
      return await readFile(path, 'utf8')
    } catch (err) { if (err.code !== 'ENOENT') throw err }
  }
  try {
    const initial = await read()
    const data = initial === undefined ? {} : record(decode(initial.replace(/^\uFEFF/, '')))
    await update(data)
    await writeFile(temporary, JSON.stringify(data, null, 2) + '\n', { mode: 0o600, flag: 'wx' })
    if (validate) await validate(temporary)
    if (await read() !== initial) throw new Error('配置已变化，请刷新后重试')
    await rename(temporary, path)
  } finally {
    await rm(temporary, { force: true }).finally(unlock)
  }
}

export async function finish(settings) {
  await settings.flush()
  const failures = settings.drainErrors()
  if (failures.length) throw new Error(failures.map(item => item.error?.message ?? String(item.error)).join('\n'))
}

export function stringList(value) {
  if (!Array.isArray(value) || value.some(item => typeof item !== 'string' || !item.trim())) throw new Error('请提供字符串列表')
  return value
}

const levels = ['off', 'minimal', 'low', 'medium', 'high', 'xhigh', 'max']
function physical(ctx, name) {
  const value = required(name, '提供商和模型 ID')
  const slash = value.indexOf('/')
  const model = slash > 0 && ctx.modelRegistry.find(value.slice(0, slash), value.slice(slash + 1))
  if (!model || model.virtual) throw new Error('找不到可用的物理模型 ' + value)
  return model
}

export function routing(pi) {
  const registered = new Map()
  return (ctx, input) => {
    if (input.action === 'routes') return [...registered.values()]
    const id = required(input.id, '路由 ID')
    const provider = 'capri-router'
    if (!/^[A-Za-z0-9_.-]{1,80}$/.test(id)) throw new Error('路由 ID 无效')
    if (input.action === 'removeRoute') {
      if (!registered.has(id)) throw new Error('此路由不属于当前会话')
      if (ctx.model?.provider === provider && ctx.model.id === id) throw new Error('请先选择其他模型')
      pi.unregisterVirtualModel(provider, id)
      registered.delete(id)
      return { removed: id }
    }
    if (!registered.has(id) && ctx.modelRegistry.find(provider, id)) throw new Error('模型标识已存在')
    physical(ctx, input.target)
    if (input.advanced) physical(ctx, input.advanced)
    if (input.retry) physical(ctx, input.retry)
    const spec = { id, provider, name: input.name || id, target: input.target, advanced: input.advanced, retry: input.retry }
    pi.registerVirtualModel({ provider, id, name: spec.name, thinkingLevels: levels,
      route(request, context) {
        if (request.reason === 'continuation' && request.previous) return request.previous
        const advanced = ['high', 'xhigh', 'max'].includes(request.thinkingLevel)
        const target = request.reason === 'retry' && spec.retry ? spec.retry : advanced && spec.advanced ? spec.advanced : spec.target
        return { model: physical(context, target), thinkingLevel: request.thinkingLevel }
      },
    })
    registered.set(id, spec)
    return spec
  }
}

async function models(env, input, write) {
  const { ModelConfig } = await env.sdk('core/model-config')
  const path = join(env.agentDir, 'models.json')
  const load = async filename => {
    const config = await ModelConfig.load(filename)
    if (config.getError()) throw new Error(config.getError())
    return config
  }
  if (!write) {
    const config = await load(path)
    return config.getProviderIds().filter(name => !isAccount(name)).map(name => {
      const provider = config.getProvider(name)
      return { name, api: provider.api, models: provider.models?.map(({ id, name, contextWindow, reasoning, input }) => ({ id, name, contextWindow, reasoning, input })),
        overrides: Object.keys(provider.modelOverrides ?? {}), configured: !!provider.apiKey }
    })
  }
  const name = required(input.provider, '提供商')
  if (!/^[\w.-]+$/.test(name) || isAccount(name) || ['__proto__', 'prototype', 'constructor'].includes(name)) throw new Error('提供商 ID 无效')
  const { stripJsonComments } = await env.sdk('utils/json')
  await changeJson(path, data => {
    const providers = record(data.providers ??= {})
    if (input.action === 'removeProvider') {
      if (!Object.hasOwn(providers, name)) throw new Error('未找到自定义提供商')
      delete providers[name]
    } else {
      const value = { ...(Object.hasOwn(providers, name) ? providers[name] : {}), ...record(input.config) }
      if (input.apiKey) value.apiKey = input.apiKey
      providers[name] = value
    }
  }, load, text => JSON.parse(stripJsonComments(text)))
  return { provider: name, saved: true, reload: true }
}

async function llama(env, input, write) {
  const signal = AbortSignal.timeout(write ? 108000 : 20000)
  if (!write && (input.action === 'search' || input.action === 'details')) {
    const { HuggingFaceClient, findHuggingFaceToken } = await env.sdk('extensions/llama/huggingface')
    const client = new HuggingFaceClient(await findHuggingFaceToken())
    const query = required(input.query, '模型或仓库名')
    return input.action === 'search' ? client.search(query, signal) : client.details(query, signal)
  }
  const { LlamaClient } = await env.sdk('extensions/llama/client')
  const client = new LlamaClient(input.url || process.env.LLAMA_BASE_URL || 'http://127.0.0.1:9931', input.url ? input.apiKey : input.apiKey || process.env.LLAMA_API_KEY)
  if (!write) return input.action === 'props' ? client.props({ signal }) : client.list({ signal })
  const model = required(input.model, '模型 ID')
  if (input.action === 'load') await client.load(model, signal)
  else if (input.action === 'unload') await client.unloadAndWait(model, signal)
  else if (input.action === 'download') await client.download(model, signal)
  else throw new Error('未知的 llama.cpp 操作')
  return { model, action: input.action }
}

export async function settings(env, input, write) {
  const { ctx, agentDir, trust, routeModel } = env
  const manager = env.settings()
  const status = () => ({ cwd: ctx.cwd, active: ctx.isProjectTrusted(), stored: trust.getEntry(ctx.cwd) })
  const modelScope = () => ({ patterns: manager.getEnabledModels(), active: ctx.scopedModels.map(({ model, thinkingLevel }) => ({ provider: model.provider, id: model.id, thinkingLevel })) })
  if (!write) {
    switch (input.action) {
      case 'trust': return status()
      case 'scope': return modelScope()
      case 'routes': return routeModel(ctx, input)
      case 'providers': return models(env, input, false)
      case 'llama': case 'props': case 'search': case 'details': return llama(env, input, false)
      case 'read': {
        const values = input.layer === 'project' ? manager.getProjectSettings() : input.layer === 'user' ? manager.getGlobalSettings() : manager.getSettings()
        return Object.fromEntries(Object.entries(values).filter(([key]) => !isAccount(key) && !/^(?:deviceId|trackingId|radius|auth)/i.test(key)))
      }
      case 'keys': {
        const { KeybindingsManager } = await env.sdk('core/keybindings')
        const bindings = KeybindingsManager.create(agentDir)
        if (bindings.getLoadError()) throw new Error(bindings.getLoadError())
        return bindings.getEffectiveConfig()
      }
      default: throw new Error('未知的 Pi 设置查询')
    }
  }
  switch (input.action) {
    case 'trust': {
      const choice = input.decision
      if (!['allow', 'deny', 'reset'].includes(choice)) throw new Error('请选择项目信任策略')
      trust.set(ctx.cwd, choice === 'reset' ? null : choice === 'allow')
      return { ...status(), restart: true }
    }
    case 'scope': manager.setEnabledModels(input.clear ? undefined : stringList(input.patterns)); break
    case 'route': case 'removeRoute': return routeModel(ctx, input)
    case 'provider': case 'removeProvider': return models(env, input, true)
    case 'load': case 'unload': case 'download': return llama(env, input, true)
    case 'default': {
      const model = physical(ctx, input.model)
      if (input.level && !levels.includes(input.level)) throw new Error('无效的思考档位')
      manager.setDefaultModelAndProvider(model.provider, model.id)
      if (input.level) manager.setDefaultThinkingLevel(input.level)
      break
    }
    case 'theme': manager.setTheme(required(input.name, '主题名')); break
    case 'keys': {
      const { KEYBINDINGS, KeybindingsManager } = await env.sdk('core/keybindings')
      const name = required(input.key, '快捷键操作名')
      if (!Object.hasOwn(KEYBINDINGS, name)) throw new Error('请使用快捷键列表中的操作名')
      await changeJson(join(agentDir, 'keybindings.json'), data => {
        if (input.reset) delete data[name]
        else data[name] = stringList(input.bindings)
      }, path => {
        const { error, bindings } = KeybindingsManager.loadFromFile(path)
        if (error || (!input.reset && !bindings[name])) throw new Error(error || '无效的快捷键')
      })
      return { saved: true, key: name }
    }
    default: throw new Error('未知的 Pi 设置操作')
  }
  await finish(manager)
  return { saved: true, reload: true }
}
