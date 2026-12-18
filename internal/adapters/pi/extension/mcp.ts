import { join } from 'node:path'
import { changeJson } from './config'
import { isAccount, record, required } from './tools'

function publicAddress(value) {
  if (!value) return
  try {
    const url = new URL(value)
    return url.origin + url.pathname
  } catch { return }
}

function serverConfig(input) {
  if (input.config) return record(input.config)
  if (!!input.url === !!input.command) throw new Error('请选择命令或远程地址')
  if (input.command) return { command: required(input.command, '命令'), args: input.args ?? [], env: input.env ?? {} }
  const url = new URL(input.url)
  if (input.type === 'sse' || !['https:', 'http:'].includes(url.protocol) || url.username || url.password) throw new Error('Pi 远程 MCP 需要 Streamable HTTP 地址')
  return { url: input.url, headers: input.headers ?? {} }
}

async function edit(env, loaded, entry, input, validate) {
  const { ctx, agentDir } = env
  const name = required(input.name, '服务名')
  if (isAccount(name) || ['__proto__', 'prototype', 'constructor'].includes(name)) throw new Error('不支持该服务名')
  if (input.action === 'reconnect') {
    if (!entry) throw new Error('服务未配置')
    await ctx.reload()
    return { name, reloaded: true }
  }
  if (entry?.scope === 'extension') throw new Error('该服务由 Pi 扩展提供，请在扩展配置中修改')
  if (input.action === 'add' && entry) throw new Error('已存在同名服务')
  if (!entry && input.action !== 'add') throw new Error('未找到此服务')
  if (input.local && !loaded.projectConfig) throw new Error('项目尚未获得 Pi 信任')
  if (loaded.servers.some(row => row.name !== name && row.name.replaceAll('-', '_') === name.replaceAll('-', '_'))) throw new Error('与现有服务的工具命名空间冲突')
  const path = input.local ? loaded.projectConfig : entry?.override || entry?.source || join(agentDir, 'mcp.json')
  const validateServer = value => {
    const result = validate(name, value)
    if (typeof result === 'string') throw new Error(result)
    if (result.auth && path === loaded.projectConfig) throw new Error('项目 MCP 配置不支持 auth')
  }
  await changeJson(path, data => {
    const servers = record(data.mcpServers ??= {})
    if (input.action === 'add') {
      if (Object.hasOwn(servers, name)) throw new Error('已存在同名配置')
      const config = serverConfig(input)
      validateServer(config)
      servers[name] = config
      return
    }
    const override = path === loaded.projectConfig && entry.scope === 'global'
    if (!Object.hasOwn(servers, name) && (!override || entry.override)) throw new Error('服务配置已变化，请刷新')
    if (input.action === 'remove') {
      if (!Object.hasOwn(servers, name)) throw new Error('所选范围没有此服务')
      delete servers[name]
      return
    }
    const config = Object.hasOwn(servers, name) ? record(servers[name]) : {}
    switch (input.action) {
      case 'toggle':
        if (typeof input.enabled !== 'boolean') throw new Error('缺少启用状态')
        config.enabled = input.enabled
        break
      case 'exposure': config.exposure = required(input.exposure, '工具可见范围'); break
      case 'toolExposure': case 'toggleTool': {
        const tool = required(input.tool, '工具名')
        if (isAccount(tool)) throw new Error('不支持此工具')
        const entries = { ...record(config.toolExposure ?? entry.config.toolExposure ?? {}) }
        if (input.action === 'toggleTool' && typeof input.enabled !== 'boolean') throw new Error('缺少启用状态')
        const exposure = input.action === 'toggleTool' ? (input.enabled ? 'inherit' : 'hidden') : input.exposure
        if (exposure === 'inherit') delete entries[tool]
        else Object.defineProperty(entries, tool, { value: required(exposure, '可见范围'), enumerable: true, configurable: true })
        config.toolExposure = entries
        break
      }
      default: throw new Error('未知的 Pi MCP 操作')
    }
    validateServer(override ? { ...entry.config, ...config } : config)
    servers[name] = config
  })
  try { await ctx.reload() } catch (error) { return { name, saved: true, reloadError: error.message } }
  return { name, saved: true, reloaded: true }
}

function signIns(pi) {
  const attempts = new Map()
  pi.on('session_shutdown', () => {
    for (const attempt of attempts.values()) attempt.controller.abort()
    attempts.clear()
  })
  return async ({ ctx, sdk }, entry, input) => {
    const name = entry.name
    const current = attempts.get(name)
    if (input.action === 'status') return { name, phase: current?.phase ?? 'idle', url: current?.url, error: current?.error, callbackRequired: !!current?.accept }
    if (input.action === 'cancel') {
      current?.controller.abort()
      return { name, cancelled: !!current }
    }
    if (input.action === 'redirect') {
      if (!current?.accept) throw new Error('当前没有等待回调的授权')
      current.accept(required(input.url, '完整回调地址'))
      current.accept = undefined
      return { name, submitted: true }
    }
    const runtime = await sdk('extensions/mcp/runtime')
    const credentials = new runtime.McpOAuthCredentialStore()
    const connection = new runtime.McpServerConnection({ entry, cwd: ctx.cwd, credentials, createTransport: runtime.createDefaultTransport, onTools() {} })
    try {
      const serverUrl = connection.oauthUrl
      if (!serverUrl) throw new Error('该服务未使用 MCP OAuth')
      if (input.action === 'logout') {
        current?.controller.abort()
        attempts.delete(name)
        const removed = credentials.remove(name, serverUrl)
        await ctx.reload()
        return { name, removed }
      }
      if (input.action && input.action !== 'login') throw new Error('未知的授权操作')
      if (current?.phase === 'waiting') return { name, url: current.url }
      const controller = new AbortController()
      const signal = AbortSignal.any([controller.signal, AbortSignal.timeout(110000)])
      const attempt = { controller, phase: 'starting' }
      attempts.set(name, attempt)
      const { promise, resolve, reject } = Promise.withResolvers()
      const prompt = {
        showAuthorizationUrl(url) {
          attempt.phase = 'waiting'
          attempt.url = url.href
          resolve({ name, url: url.href, message: '请在浏览器完成授权，完成后重新连接服务' })
        },
        promptForRedirectUrl(signal) {
          return new Promise(accept => {
            attempt.accept = accept
            signal.addEventListener('abort', () => accept(undefined), { once: true })
          })
        },
      }
      void runtime.signInMcpServer({ serverUrl, store: credentials.forServer(name, serverUrl), settings: connection.oauthSettings(), signal, prompt })
        .then(() => {
          attempt.phase = 'completed'
          resolve({ name, message: '已授权，请重新连接服务' })
        }).catch(error => {
          attempt.phase = signal.aborted ? 'cancelled' : 'failed'
          attempt.error = String(error.message)
          reject(error)
        }).finally(() => { attempt.accept = undefined; attempt.url = undefined })
      return await promise
    } finally { await connection.close() }
  }
}

function describe(entry, active, status) {
  const { name, config } = entry
  const rows = active.filter(row => row.server === name)
  const tools = rows.map(({ name, description, inputSchema }) => ({ name, description, inputSchema, enabled: true }))
  for (const [key, value] of Object.entries(config.toolExposure ?? {})) {
    if (value === 'hidden' && !key.includes('*') && !isAccount(key) && !tools.some(row => row.name === key)) tools.push({ name: key, enabled: false })
  }
  return { name, source: entry.override || entry.source, url: publicAddress(config.url), exposure: config.exposure ?? 'codemode',
    status: config.enabled === false ? 'disabled' : status || (rows.length ? 'connected' : 'disconnected'), tools, toolCount: tools.length }
}

export function mcp(pi) {
  const auth = signIns(pi)
  return async (env, route, input) => {
    const { ctx, tools, sdk, agentDir } = env
    const { loadMcpConfig } = await sdk('extensions/mcp/config')
    const loaded = loadMcpConfig({ cwd: ctx.cwd, agentDir, projectTrusted: ctx.isProjectTrusted() })
    const registered = pi.getMcpServers().filter(item => !loaded.servers.some(row => row.name === item.name))
      .map(item => ({ ...item, source: item.extensionPath, scope: 'extension' }))
    const entries = [...loaded.servers, ...registered].filter(row => !isAccount(row.name))
    if (route === 'mcp/list') {
      const active = tools.mcpTools(ctx)
      if (!entries.length && loaded.errors.length) throw new Error(loaded.errors.join('\n'))
      return entries.map(row => describe(row, active, input.nativeStatus?.[row.name]))
    }
    const entry = entries.find(row => row.name === (input.server ?? input.name))
    if (route === 'mcp/manage') {
      if (input.server != null) throw new Error('服务名无效')
      const { validateMcpServerConfig } = await sdk('core/mcp-servers')
      return edit(env, loaded, entry, input, validateMcpServerConfig)
    }
    if (!entry) throw new Error('未找到此 MCP 服务')
    if (route === 'mcp/auth') return auth(env, entry, input)
    if (entry.config.enabled === false) throw new Error('服务已停用')
    if (route === 'mcp/read-resource') {
      const name = input.action === 'resources' ? 'list_mcp_resources' : input.action === 'templates' ? 'list_mcp_resource_templates' : 'read_mcp_resource'
      const args = name === 'read_mcp_resource' ? { server: entry.name, uri: required(input.uri, '资源 URI') } : { server: entry.name, ...(input.cursor ? { cursor: input.cursor } : {}) }
      const result = await tools.call(ctx, name, args, AbortSignal.timeout(22000))
      return result.structuredContent ?? result
    }
    if (route === 'mcp/call') {
      const item = tools.mcpTools(ctx).find(row => row.server === entry.name && row.name === input.tool)
      if (!item) throw new Error('当前服务未提供这个工具')
      const result = await tools.call(ctx, item.native, input.args ?? {})
      return result.structuredContent ?? result
    }
    throw new Error('未知的 MCP 操作')
  }
}
