import { basename } from 'node:path'
import { setTimeout as delay } from 'node:timers/promises'
import { isAccount, moduleFor, scoped as service } from './harness_services.mjs'
import { presetModule, presetRoster } from './harness_presets.mjs'
import { runTool } from './harness_tools.mjs'

async function plugins(ctx) {
  const { readPluginInventory } = await moduleFor(ctx, 'dsh-host-plugin-inventory')
  const { entries, agentPresets } = await readPluginInventory(ctx, () => undefined)
  const rows = []
  function add(entry, source) {
    if (isAccount(entry.moduleName)) return
    const name = entry.entryId || basename(entry.moduleName)
    const description = entry.moduleName.startsWith('@') ? entry.moduleName : basename(entry.moduleName)
    rows.push({ name, source, description, status: entry.fiberPhase, enabled: typeof entry.enabled === 'boolean' ? entry.enabled : undefined })
  }
  for (const entry of entries) add(entry, 'DSH')
  for (const preset of agentPresets ?? []) {
    for (const row of preset.rows) add(row, preset.name || preset.id)
  }
  return rows
}

async function agents(ctx, agent) {
  const registry = ctx.get('agentPresets')
  const rows = []
  const active = registry?.composedPreset(agent.ctx)
  if (registry) {
    for (const preset of await presetRoster(registry)) {
      rows.push({
        name: preset.id, description: [preset.name, preset.description, preset.broken].filter(Boolean).join(' · '),
        scope: 'preset', isDefault: preset.isDefault, enabled: !preset.broken, active: preset.id === active,
      })
    }
  }
  const tools = service(ctx, agent, 'tools')
  function addDelegation(row) {
    if (row.group && Array.isArray(row.config)) return row.config.forEach(addDelegation)
    if (row.name !== '@deepseek-ai/dsh-tool-subagent') return
    const { provider, toolName = 'subagent' } = row.config ?? {}
    if (!provider || !ctx.get('subagents')?.getProvider(provider)) return
    const definition = tools?.get(toolName, agent)
    if (definition) rows.push({ name: provider, scope: 'delegation', toolName, description: definition.description, enabled: true })
  }
  for (const entry of ctx.loader.entries()) {
    if (entry.disabled) continue
    const row = entry.options
    if (row.name === presetModule && row.config?.id === active) row.config.plugins.forEach(addDelegation)
    else if (!row.group) addDelegation(row)
  }
  return rows
}

async function workflows(agent) {
  const runs = new Map()
  for (const { type, data } of await agent.session.readEvents(agent.session.inheritedEventCount)) {
    if (!type.startsWith('tool-workflow/')) continue
    const { runId } = data
    if (type === 'tool-workflow/run-start') runs.set(runId, { name: data.name, members: new Map() })
    const run = runs.get(runId)
    if (!run) continue
    if (type === 'tool-workflow/run-end') run.status = data.stopReason
    if (type === 'tool-workflow/agent-start') run.members.set(data.seq, { label: data.label, phase: data.phase })
    if (type === 'tool-workflow/agent-end' && run.members.has(data.seq)) run.members.get(data.seq).outcome = data.outcome
  }
  return [...runs].reverse().map(([runId, run]) => ({
    runId, name: run.name, status: run.status, members: [...run.members.values()],
  }))
}

async function servers(ctx, agent) {
  const rows = new Map()
  const manager = service(ctx, agent, 'mcpManager')
  await manager?.whenSettled?.(AbortSignal.timeout(2500))
  for (const item of manager?.list() ?? []) {
    const { name, status } = item
    rows.set(name, { name, status: status.state, authStatus: item.authorization?.phase,
      toolCount: status.toolCount, tools: [] })
  }
  const activating = []
  const timeout = delay(1500, 'starting', { ref: false })
  for (const entry of ctx.loader.entries()) {
    if (entry.options.name !== '@deepseek-ai/dsh-mcp-client') continue
    const name = entry.options.config?.serverName
    if (typeof name !== 'string' || !name || rows.has(name)) continue
    const row = { name, status: entry.disabled ? 'disabled' : undefined, tools: [] }
    rows.set(name, row)
    if (!entry.disabled && entry.fiber) {
      const active = entry.fiber.await().then(() => undefined, () => 'failed')
      activating.push(Promise.race([active, timeout]).then(status => { row.status = status }))
    }
  }
  // A new ACP session can be ready before independently mounted clients finish their first handshake.
  await Promise.all(activating)
  const namespaces = [...rows.keys()].sort((a, b) => b.length - a.length)
  for (const tool of service(ctx, agent, 'tools').getAll(agent)) {
    if (!tool.name.startsWith('mcp__')) continue
    const name = namespaces.find(n => tool.name.startsWith('mcp__' + n + '__')) || tool.name.split('__')[1]
    if (!name) continue
    const row = rows.get(name) ?? { name, tools: [] }
    row.status ??= 'connected'
    row.tools.push({ name: tool.name, description: tool.description, inputSchema: tool.parameters })
    rows.set(name, row)
  }
  return [...rows.values()]
}

// Use the resource service directly: only the three named MCP resource operations
// are exposed, never an arbitrary tool dispatch or another session's provider.
async function resources(ctx, agent, server, method, signal) {
  const runtime = service(ctx, agent, 'mcpResources')
  const items = []
  const cursors = new Set()
  let cursor
  do {
    const page = await runtime.request(server, { method, cursor }, { agent, signal })
    const key = method === 'resources/list' ? 'resources' : 'resourceTemplates'
    for (const item of page[key]) {
      items.push({ name: item.name, description: item.description, uri: item.uri, uriTemplate: item.uriTemplate })
    }
    cursor = page.nextCursor
    if (cursors.has(cursor)) throw new Error('MCP 资源游标重复')
    cursors.add(cursor)
  } while (cursor)
  return items
}

async function mcp(ctx, agent, params, read) {
  const rows = await servers(ctx, agent)
  const runtime = service(ctx, agent, 'mcpResources')
  const tools = service(ctx, agent, 'tools')
  const signal = AbortSignal.timeout(10000)
  if (read) {
    const { server, uri } = params
    if (!runtime || !tools.get('read_mcp_resource', agent) || !rows.some(row => row.name === server && row.status !== 'disabled')) {
      throw new Error('MCP 服务不可用')
    }
    return runtime.request(server, { method: 'resources/read', uri }, { agent, signal })
  }
  if (runtime) await Promise.all(rows.map(async row => {
    if (row.status && row.status !== 'connected') return
    for (const method of ['resources/list', 'resources/templates/list']) {
      const tool = method === 'resources/list' ? 'list_mcp_resources' : 'list_mcp_resource_templates'
      if (!tools.get(tool, agent)) continue
      try {
        const key = method === 'resources/list' ? 'resources' : 'resourceTemplates'
        row[key] = await resources(ctx, agent, row.name, method, signal)
        row.status ??= 'connected'
      } catch (error) {
        row.resourceError = error.message
        if (error.code === 'MCP_SERVER_UNAVAILABLE') row.status = 'unavailable'
      }
    }
  }))
  return rows
}

async function changes(ctx, agent) {
  const wc = ctx.get('workspaceChanges')
  if (!wc) return { files: [] }
  const events = await agent.session.readEvents(agent.session.inheritedEventCount)
  const seqs = []
  for (const event of events) {
    if (event.type === 'workspace/changes' && typeof event.seq === 'number') seqs.push(event.seq)
  }
  if (!seqs.length) return { files: [] }
  const signal = AbortSignal.timeout(10000)
  const maxFiles = 200
  const maxBytes = 2 << 20
  let totalBytes = 0
  const byPath = new Map()
  for (const seq of seqs) {
    const summary = wc.summary(agent.session.id, seq)
    if (!summary?.files?.length) continue
    for (let index = 0; index < summary.files.length; index++) {
      if (totalBytes >= maxBytes) break
      const cmp = await wc.diff(agent.session.id, seq, index, signal)
      if (!cmp || cmp.kind !== 'text' || !Array.isArray(cmp.hunks) || cmp.hunks.length === 0) continue
      const path = String(cmp.display || cmp.path || '').trim()
      if (!path) continue
      const existing = byPath.get(path)
      if (!existing && byPath.size >= maxFiles) continue
      const status = !cmp.before ? 'added' : !cmp.after ? 'deleted' : 'modified'
      const lines = [
        `--- ${cmp.before ? 'a/' + path : '/dev/null'}`,
        `+++ ${cmp.after ? 'b/' + path : '/dev/null'}`,
      ]
      let added = 0
      let deleted = 0
      for (const hunk of cmp.hunks) {
        lines.push(`@@ -${hunk.oldStart},${hunk.oldLines} +${hunk.newStart},${hunk.newLines} @@`)
        for (const line of hunk.lines) {
          lines.push(line)
          if (line.startsWith('+')) added++
          else if (line.startsWith('-')) deleted++
        }
      }
      const patch = lines.join('\n') + '\n'
      if (totalBytes + patch.length > maxBytes) continue
      totalBytes += patch.length
      if (existing) {
        existing.patch += '\n' + patch
        existing.additions += added
        existing.deletions += deleted
        if (existing.status !== status) existing.status = 'modified'
      } else {
        byPath.set(path, { path, patch, additions: added, deletions: deleted, status })
      }
    }
  }
  return { files: [...byPath.values()] }
}

export async function catalog(ctx, agent, method, params) {
  const current = () => agent.id === params.sessionId && agent.session.id === params.sessionId &&
    agent.session.header.origin !== 'subagent' && ctx.agents.get(agent.id) === agent
  if (!current()) throw new Error('会话不可用')
  let items
  switch (method) {
    case '_capri/catalog/plugins': items = await plugins(ctx); break
    case '_capri/catalog/agents': items = await agents(ctx, agent); break
    case '_capri/catalog/workflows': items = await workflows(agent); break
    case '_capri/catalog/changes': items = await changes(ctx, agent); break
    case '_capri/catalog/mcp': items = await mcp(ctx, agent, params, false); break
    case '_capri/catalog/read': items = await mcp(ctx, agent, params, true); break
    case '_capri/catalog/call': {
      const row = (await servers(ctx, agent)).find(row => row.name === params.server)
      if (row?.status !== 'connected' || !row.tools.some(tool => tool.name === params.tool)) {
        throw new Error('当前 MCP 服务未提供该工具')
      }
      items = await runTool(ctx, agent, params.tool, params.args ?? {}, AbortSignal.timeout(105000))
      break
    }
    default: throw new Error('未知的目录操作')
  }
  if (!current()) throw new Error('会话已切换')
  return { sessionId: agent.id, items }
}
