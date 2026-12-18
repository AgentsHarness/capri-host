import { dataOnly, isAccount, mount, record, required, service } from './harness_services.mjs'
import { ordinarySession } from './harness_automation.mjs'
import { shareLifetime } from './harness_activity.mjs'

// Loading the native owner restores existing links and may immediately dial
// a saved Relay. Only the explicit enable command can start that lifecycle.
async function enable(ctx) {
  if (!ctx.get('connection')) await mount(ctx.isolate('webServer'), 'dsh-client-connection')
  if (!ctx.get('fileUploads')) await mount(ctx, 'dsh-client-file-upload')
  if (!ctx.get('sessionController')) await mount(ctx, 'dsh-api-session-controller')
  service(ctx, 'sessionController')
  if (!ctx.get('liveshareShares')) await mount(ctx, 'dsh-experimental-liveshare')
  return service(ctx, 'liveshareShares')
}

function lifetime(ctx, rows, prior = []) {
  const until = new Map(prior.map(id => [id, 0]))
  for (const row of rows) {
    const expires = row.expiresAt ? Date.parse(row.expiresAt) : Infinity
    for (const id of row.sessionIds) until.set(id, Math.max(until.get(id) ?? 0, expires))
  }
  for (const [id, expires] of until) shareLifetime(ctx.agents.get(id), expires)
}

function permission(input) {
  const { sessionMode, allowsFork, ttlMinutes } = input
  if (sessionMode !== undefined && !['view', 'write'].includes(sessionMode)) throw new Error('分享权限无效')
  if (allowsFork !== undefined && typeof allowsFork !== 'boolean') throw new Error('分支选项无效')
  if (ttlMinutes !== undefined && (!Number.isSafeInteger(ttlMinutes) || ttlMinutes < 0)) throw new Error('分享时长无效')
  return { sessionMode, allowsFork, ttlMinutes: ttlMinutes === 0 ? null : ttlMinutes }
}

function capabilityOffers(api) {
  return api.capabilities().capabilities.filter(item => !isAccount(item.plugin) && !isAccount(item.package))
    .map(item => ({ plugin: item.plugin, package: item.package, endpoints: item.endpoints.filter(e => !isAccount(e)) }))
    .filter(item => item.endpoints.length)
}

// Expand an explicit selection into the concrete allowed endpoint names.
// Future plugin updates cannot silently add methods to an existing share.
function selectedCapabilities(api, input) {
  const offers = capabilityOffers(api)
  dataOnly(input)
  return Object.entries(record(input, '插件权限')).map(([plugin, endpoints]) => {
    const allowed = offers.find(item => item.plugin === plugin)
    if (!allowed || !Array.isArray(endpoints) || endpoints.some(e => !allowed.endpoints.includes(e))) {
      throw new Error('不支持的分享权限 · ' + plugin)
    }
    return { plugin, mode: 'selected', endpoints }
  })
}

export async function share(ctx, agent, input, write) {
  let api = ctx.get('liveshareShares')
  if (!write && input.action === 'status') return { enabled: !!api, relay: api?.relay().effective }
  if (write && input.action === 'enable') api = await enable(ctx)
  if (!api && !write && input.action === 'list' && input.activeOnly) return []
  if (!api) throw new Error('请先启动 DSH LiveShare')
  if (!write && input.action === 'offers') return capabilityOffers(api)
  if (write && input.action === 'setRelay') {
    const url = new URL(required(input.url, '中继地址'))
    if (!['http:', 'https:'].includes(url.protocol) || url.username || url.password || url.search || url.hash) throw new Error('请填写中继服务的基础地址')
    return api.setRelay({ relayUrl: url.href })
  }
  if (write && input.action === 'clearRelay') return api.setRelay({ relayUrl: null })
  if (write && input.action === 'test') return api.testRelay()

  const { shares } = await api.list()
  lifetime(ctx, shares, [agent.id])
  const mine = shares.filter(row => row.sessionIds.includes(agent.id))
  if (write && input.action === 'enable') return { enabled: true, relay: api.relay().effective, shares: mine }
  if (!write && input.action === 'list') return mine
  if (write && input.action === 'create') {
    const { sessionMode, allowsFork, ttlMinutes } = permission(input)
    const allowedSubjectIds = input.allowedSubjectIds
    if (allowedSubjectIds !== undefined && (!Array.isArray(allowedSubjectIds) || allowedSubjectIds.length === 0 ||
        allowedSubjectIds.some(id => typeof id !== 'string' || !id.trim()))) throw new Error('请填写允许访问的用户标识')
    const created = await api.create({ sessionId: agent.id, sessionTitle: input.title, shareIdPrefix: input.prefix,
      sessionMode: sessionMode ?? 'view', allowsFork: allowsFork ?? false, ttlMinutes: ttlMinutes ?? undefined,
      accessMode: allowedSubjectIds ? 'selected' : 'open', allowedSubjectIds })
    // The creation DTO lacks the expiry returned by list(). Keep this
    // attachment for the requested lifetime even if the viewer closes.
    const expiresAt = ttlMinutes ? new Date(Date.now() + ttlMinutes * 60000).toISOString() : undefined
    lifetime(ctx, [...shares, { ...created, expiresAt }])
    return created
  }
  const shareId = required(input.shareId, '分享 ID')
  const current = mine.find(row => row.shareId === shareId)
  if (!current) throw new Error('当前会话没有这条分享')
  if (!write) {
    if (input.action !== 'audit') throw new Error('未知的分享查询')
    const { events } = await api.audit({ shareId })
    return events.map(({ id, action, createdAt, actor }) => ({ id, action, createdAt, actor }))
  }
  const rest = shares.filter(row => row.shareId !== shareId)
  switch (input.action) {
    case 'reconnect':
      await api.reconnect({ shareId })
      return { shareId, reconnected: true }
    case 'stop': {
      const result = await api.stop({ shareId })
      lifetime(ctx, rest, current.sessionIds)
      return result
    }
    case 'permissions': {
      const result = await api.updatePermissions({ shareId, ...permission(input) })
      lifetime(ctx, [...rest, { ...current, expiresAt: result.expiresAt }])
      return result
    }
    case 'plugins': {
      const viewerPlugins = selectedCapabilities(api, input.plugins)
      return api.setCapabilities({ shareId, viewerPluginAccess: viewerPlugins.length ? 'custom' : 'none', viewerPlugins })
    }
    case 'primary': return api.setPrimarySession({ shareId, sessionId: agent.id })
    case 'add': case 'remove': {
      const other = required(input.destination, '关联会话 ID')
      if (other === agent.id) throw new Error('请选择另一个会话')
      if (input.action === 'add') {
        const header = await ordinarySession(ctx, other)
        if (header.cwd !== agent.session.header.cwd) throw new Error('只能添加同一工作目录的会话')
      } else if (!current.sessionIds.includes(other)) throw new Error('该会话不在分享中')
      const request = { shareId, sessionIds: [other] }
      const result = input.action === 'add' ? await api.addSessions(request) : await api.removeSessions(request)
      lifetime(ctx, [...rest, { ...current, sessionIds: result.sessionIds }], current.sessionIds)
      return result
    }
    default: throw new Error('未知的分享操作')
  }
}
