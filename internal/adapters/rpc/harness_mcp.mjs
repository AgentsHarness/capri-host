import { setTimeout as delay } from 'node:timers/promises'
import { dataOnly, mount, record, required, service } from './harness_services.mjs'

const managerModule = '@deepseek-ai/dsh-mcp-manager'

function serverEntry(input) {
  const entry = { enabled: input.enabled ?? true }
  if (!!input.command === !!input.url) throw new Error('请选择命令或远程地址')
  if (input.command) {
    return { ...entry, transport: 'stdio', command: required(input.command, '命令'), args: input.args ?? [], env: input.env ?? {} }
  }
  if (input.type === 'sse') throw new Error('DSH 远程 MCP 使用 Streamable HTTP 协议')
  const url = new URL(input.url)
  if (!['http:', 'https:'].includes(url.protocol) || url.username || url.password) throw new Error('MCP 服务地址无效')
  const remote = { ...entry, transport: 'streamable-http', url: input.url, headers: input.headers ?? {} }
  if (input.oauth) remote.oauth = record(input.oauth)
  return remote
}

async function authorize(ctx, api, name, input) {
  const current = () => api.list().find(row => row.name === name)?.authorization
  switch (input.action) {
    case 'logout': return api.signOut(name)
    case 'cancel': return api.cancelAuthorization(name, required(input.id, '授权请求 ID'))
    case 'status': return current() ?? { phase: 'idle' }
    case undefined: case 'login': break
    default: throw new Error('未知的 MCP 认证操作')
  }
  if (!ctx.get('webServer')) await mount(ctx, 'dsh-host-webserver', { host: '127.0.0.1', port: 0 })
  let attempt = await api.startAuthorization(name)
  for (let n = 0; n < 150 && attempt?.phase === 'starting'; n++) {
    await delay(100)
    attempt = current()
  }
  if (!attempt || attempt.phase === 'failed') throw new Error(attempt?.lastError ?? 'MCP 授权失败')
  return { id: attempt.id, url: attempt.authorizationUrl, message: attempt.phase }
}

export async function manageMcp(ctx, input, auth) {
  const name = required(input.name, 'MCP 服务名')
  if (!/^[A-Za-z0-9_-]{1,32}$/.test(name)) throw new Error('DSH 服务名称仅允许 1–32 位字母、数字、下划线和连字符')
  const api = ctx.get('mcpManager')
  if (auth) return authorize(ctx, service(ctx, 'mcpManager'), name, input)
  if (input.action === 'restart') return service(ctx, 'mcpManager').restart(name)
  if (input.action === 'probe') return service(ctx, 'mcpManager').probe(name)
  dataOnly(input)
  const editor = service(ctx, 'configEditor')
  const manager = editor.entries().find(row => row.options.name === managerModule)
  // An unmodified ACP profile has no manager. Insert one only on the user's
  // first addition, so Settings can persist subsequent path-addressed edits.
  if (!manager && !api && input.action === 'add') {
    // A declaration's own config is inherited by Settings. Keep that layer
    // empty so the first added server can also be removed by an unset edit.
    serverEntry(input)
    await editor.insert({ id: 'mcp-manager', name: managerModule, config: { servers: {} } })
    if (!ctx.get('mcpManager')) throw new Error('DSH 无法启动 MCP 管理器')
    return manageMcp(ctx, input, false)
  }
  if (!manager || !api) throw new Error('此服务由 DSH 配置或插件声明，请在其来源处管理')
  const settings = service(ctx, 'settings')
  const ns = manager.options.id
  const row = settings.describe({ redactSecrets: true }).find(row => row.ns === ns)
  if (!row) throw new Error('无法编辑当前 MCP 配置')
  const exists = Object.hasOwn(api.config.servers.get(), name)
  if (input.action !== 'add' && !exists) throw new Error('未找到可编辑的同名服务')
  const path = ['servers', name]
  let edit
  switch (input.action) {
    case 'add':
      if (exists) throw new Error('已存在同名 MCP 服务')
      edit = { op: 'set', path, value: serverEntry(input) }
      break
    case 'remove':
      if (!Object.hasOwn(row.user?.servers ?? {}, name)) throw new Error('该服务来自基础配置，可以停用')
      edit = { op: 'unset', path }
      break
    case 'toggle':
      if (typeof input.enabled !== 'boolean') throw new Error('缺少启用状态')
      edit = { op: 'set', path: [...path, 'enabled'], value: input.enabled }
      break
    case 'oauth':
      edit = { op: 'set', path: [...path, 'oauth'], value: { credentialKey: 'mcp-client/' + name, ...record(input.oauth ?? {}) } }
      break
    default: throw new Error('未知的 MCP 设置操作')
  }
  await settings.mutate(ns, [edit], row.revision)
  // Settings commits before the manager has drained the old client or
  // published tools for the new one. Wait on this server's own lifecycle.
  const enabled = api.config.servers.get()[name]?.enabled
  for await (const rows of api.watch(AbortSignal.timeout(8000))) {
    const row = rows.find(item => item.name === name)
    if (!row && enabled === undefined) return { name, updated: true }
    if (!row) continue
    const { state, attempt } = row.status
    if (enabled === false && state === 'disabled' ||
        enabled === true && state !== 'disabled' && !(state === 'connecting' && attempt === 0)) {
      return { name, updated: true, status: state }
    }
  }
  return { name, updated: true, pending: true }
}
