import { runTool } from './harness_tools.mjs'
import { refreshResources } from './harness_activity.mjs'
import { dataOnly, isAccount, moduleFor, record, required, scoped, service } from './harness_services.mjs'
import { manageMcp } from './harness_mcp.mjs'
import { hosts, terminal, workflow } from './harness_terminal.mjs'
import { schedule } from './harness_automation.mjs'
import { sidechat, workspace } from './harness_workspace.mjs'
import { share } from './harness_share.mjs'
import { plugins, presets, skills } from './harness_extensions.mjs'
import { documents, speech } from './harness_media.mjs'
import { browser, review } from './harness_review.mjs'

function checkSetting(value) {
  if (!value || typeof value !== 'object') return
  for (const [key, child] of Object.entries(value)) {
    if (isAccount(key)) throw new Error('不支持修改该设置')
    checkSetting(child)
  }
}

async function settings(ctx, input, write) {
  if (!write && input.action === 'providers') return ctx.llm.listConfigurableProviders().filter(row => !isAccount(row.provider))
  if (!write && input.action === 'models') return ctx.llm.listModels(required(input.provider, '提供商'))
  if (!write && input.action === 'discover') {
    const { provider, baseURL, api, apiKey } = input
    return ctx.llm.discoverModels('llm-pi-ai', { provider, baseURL, api, apiKey }, AbortSignal.timeout(20000))
  }
  if (input.action === 'credential' || input.action === 'forget') {
    const { credentialRef } = await moduleFor(ctx, 'dsh-credentials')
    const ref = credentialRef(required(input.ref, '凭据引用'))
    if (isAccount(ref)) throw new Error('请使用模型或 MCP 凭据引用')
    const store = service(ctx, 'credentials')
    if (write && input.action === 'credential') await store.set(ref, required(input.value, '密钥'))
    if (write && input.action === 'forget') await store.unset(ref)
    return { ref, configured: (await store.describe(ref)).configured }
  }
  const api = service(ctx, 'settings')
  const rows = () => api.describe({ redactSecrets: true }).filter(row =>
    !isAccount(row.ns) && !['mcp-manager', 'credentials', 'authorization', 'acp', 'plugin-manager'].includes(row.ns))
  if ((!write && input.action === 'logPolicy') || (write && input.action === 'logUpload')) {
    const ns = 'session-log-deepseek'
    const current = () => rows().find(row => row.ns === ns)
    if (write) {
      if (typeof input.enabled !== 'boolean' || !current()) throw new Error('会话日志配置不可用')
      await api.update(ns, { enabled: input.enabled }, input.revision ?? current().revision)
    }
    const row = current()
    return { sessionLogUpload: row?.value.enabled, revision: row?.revision,
      feedbackSharing: ctx.get('sessionTelemetry')?.sharing ?? 'disabled' }
  }
  const ns = input.namespace
  if (!write && input.action === 'list') {
    return { writable: api.writable, entries: rows().map(({ ns, revision, applies }) => ({ name: ns, revision, applies })) }
  }
  const current = rows().find(row => row.ns === ns)
  if (!current) throw new Error('当前配置不含该设置项')
  if (!write) {
    if (input.action === 'read') return { name: ns, value: current.value, base: current.base, user: current.user, revision: current.revision }
    if (input.action === 'schema') return current.schema
    throw new Error('未知的设置查询')
  }
  const revision = input.revision ?? current.revision
  if (!Number.isSafeInteger(revision)) throw new Error('无效的配置版本')
  dataOnly(input)
  checkSetting(input)
  if (input.action === 'update') await api.update(ns, record(input.patch), revision)
  else if (input.action === 'mutate') {
    if (!Array.isArray(input.ops) || !input.ops.length) throw new Error('缺少设置操作')
    const edits = input.ops.map(({ op, path, value }) => {
      if (!Array.isArray(path) || !path.length || !path.every(key => typeof key === 'string' && key && !isAccount(key))) throw new Error('设置路径无效')
      if (op === 'unset') return { op, path }
      if (op === 'set' && value !== undefined) return { op, path, value }
      throw new Error('仅支持 set 和 unset')
    })
    await api.mutate(ns, edits, revision)
  } else throw new Error('未知的设置操作')
  const result = rows().find(row => row.ns === ns)
  return { name: ns, value: result?.value, revision: result?.revision }
}

function tools(ctx, agent, input, write) {
  const rows = scoped(ctx, agent, 'tools').getAll(agent).filter(tool => !isAccount(tool.name) && !tool.name.startsWith('mcp__'))
  if (!write && input.action === 'list') return rows.map(tool => ({ name: tool.name, description: tool.description }))
  const name = required(input.name, '工具名')
  const tool = rows.find(row => row.name === name)
  if (!tool) throw new Error('当前会话没有这个工具')
  if (!write && input.action === 'read') return { name, description: tool.description, inputSchema: tool.parameters }
  if (write && input.action === 'call') return runTool(ctx, agent, name, record(input.args ?? {}), AbortSignal.timeout(110000))
  throw new Error('未知的工具操作')
}

function operation(ctx, agent, route, input) {
  switch (route) {
    case 'settings/read': return settings(ctx, input, false)
    case 'settings/manage': return settings(ctx, input, true)
    case 'tools/read': return tools(ctx, agent, input, false)
    case 'tools/manage': return tools(ctx, agent, input, true)
    case 'mcp/manage': case 'mcp/auth': return manageMcp(ctx, input, route === 'mcp/auth')
    case 'terminal/read': case 'terminal/manage': return terminal(ctx, agent, input, route.endsWith('/manage'))
    case 'hosts/read': case 'hosts/manage': return hosts(ctx, agent, input, route.endsWith('/manage'))
    case 'workflows/inspect': case 'workflows/manage': return workflow(ctx, agent, input, route.endsWith('/manage'))
    case 'schedule/read': case 'schedule/manage': return schedule(ctx, agent, input, route.endsWith('/manage'))
    case 'workspace/read': case 'workspace/manage': return workspace(ctx, agent, input, route.endsWith('/manage'))
    case 'share/read': case 'share/manage': return share(ctx, agent, input, route.endsWith('/manage'))
    case 'sidechat/read': case 'sidechat/manage': return sidechat(ctx, agent, input, route.endsWith('/manage'))
    case 'plugins/inspect': case 'plugins/manage': return plugins(ctx, agent, input, route.endsWith('/manage'))
    case 'skills/inspect': case 'skills/manage': return skills(ctx, agent, input, route.endsWith('/manage'))
    case 'agents/inspect': case 'agents/manage': return presets(ctx, agent, input, route.endsWith('/manage'))
    case 'documents/read': case 'documents/manage': return documents(ctx, agent, input, route.endsWith('/manage'))
    case 'speech/read': case 'speech/manage': return speech(ctx, agent, input, route.endsWith('/manage'))
    case 'browser/read': case 'browser/manage': return browser(ctx, agent, input, route.endsWith('/manage'))
    case 'review/read': case 'review/manage': return review(ctx, agent, input, route.endsWith('/manage'))
    default: throw new Error('不支持的 DSH 操作')
  }
}

export async function manage(ctx, agent, params) {
  const { sessionId, route, input } = params
  const current = () => agent.id === sessionId && agent.session.id === sessionId && ctx.agents.get(sessionId) === agent
  if (!current()) throw new Error('会话不可用')
  const value = await operation(ctx, agent, route, record(input ?? {}))
  if (!current()) throw new Error('会话已切换')
  refreshResources(agent)
  return { sessionId, route, value: value ?? {} }
}
