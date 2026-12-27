import { realpath } from 'node:fs/promises'
import { moduleFor, mount, record, recordedPreset, required, scoped, service } from './harness_services.mjs'
import { runTool } from './harness_tools.mjs'

let activation
let scheduleScope
let ensureSchedule

// ACP owns its attached Agents. A scheduled delivery or explicit relay can
// also target a cold session. Hold the native writer only for that work so
// that the next ACP resume can acquire it normally.
function activationProvider(ctx, config, changed) {
  const handles = new Map()
  const pending = new Map()
  const closing = new Map()
  const releaseIdle = agent => { void release(agent).catch(error => ctx.logger.warn(error.message)) }
  async function release(agent) {
    const handle = handles.get(agent.id)
    if (!handle || handle.agent !== agent || agent.status !== 'idle') return
    handles.delete(agent.id)
    const visible = agent.session.header.origin !== 'side'
    const close = handle.dispose().finally(() => {
      closing.delete(agent.id)
      changed(visible ? agent.id : undefined)
    })
    closing.set(agent.id, close)
    await close
  }
  ctx.on('agent/status', ({ agent, status }) => {
    if (status === 'idle' && handles.has(agent.id)) {
      setImmediate(releaseIdle, agent)
    }
  })
  ctx.effect(() => async () => { await Promise.allSettled([...handles.values()].map(h => h.dispose())) })
  const open = async (id, create) => {
    if (closing.has(id)) await closing.get(id)
    if (service(ctx, 'workspaceRegistry').archivedSessionIds.includes(id)) throw new Error('请先恢复已归档的会话')
    const active = ctx.agents.get(id)
    if (active) {
      if (active.session.header.origin === 'subagent') throw new Error('请通过子代理入口投递')
      return active
    }
    const stored = await ctx.sessionPersistence.stat(id)
    if (!stored && !create) {
      // DSH only creates a reserved new_once destination on this exact miss.
      const { RemoteError } = await moduleFor(ctx, 'dsh-typert-protocol')
      throw new RemoteError('session/not-found', '目标会话不存在', { sessionId: id })
    }
    if (stored?.header.origin === 'subagent') throw new Error('目标会话属于子代理')
    const { installModelSelection } = await moduleFor(ctx, 'dsh-agent')
    const preset = stored ? await recordedPreset(ctx, id) : create?.agentPreset
    const options = {
      agentOptions: { provider: config.provider, model: config.model },
      async setup(scope) {
        installModelSelection(scope)
        if (preset) await service(ctx, 'agentPresets').mount(scope, preset)
      },
    }
    const handle = stored
      ? await ctx.agents.resume({ ...options, resumeSessionId: id })
      : await ctx.agents.create({ ...options, sessionId: id, meta: { cwd: await realpath(create.cwd), agentPreset: preset } })
    // Recovery may only inspect the previous destination's inbox, or a
    // caller can cancel before enqueueing. Neither produces an idle event.
    // Give the native scheduler time to join a workspace before rechecking.
    const idle = setTimeout(releaseIdle, 30000, handle.agent)
    idle.unref()
    handles.set(id, { agent: handle.agent, dispose() {
      clearTimeout(idle)
      return handle.dispose()
    } })
    changed()
    if (!stored) {
      try { await ctx.sessions.flush(handle.agent.session) }
      catch (error) { await release(handle.agent); throw error }
    }
    return handle.agent
  }
  const resolve = (id, create) => {
    if (!pending.has(id)) pending.set(id, open(id, create).finally(() => pending.delete(id)))
    return pending.get(id)
  }
  return {
    busy: () => handles.size > 0 || closing.size > 0,
    async settle(id) { if (closing.has(id)) await closing.get(id) },
    async resolveAgent(id) { return { agent: await resolve(id) } },
    async create(request) { await resolve(request.sessionId, request); return { sessionId: request.sessionId } },
  }
}

export function registerAutomation(ctx, config, send) {
  const nativeTurns = new WeakMap()
  const executing = new Set()
  let changes = Promise.resolve()
  const refresh = async committed => {
    const tasks = await scheduleScope.get('schedule')?.catalog() ?? []
    const active = tasks.filter(task => task.status === 'active' || task.executionActive)
    const targets = active.map(task => task.target.sessionId).filter(Boolean)
    const busy = active.length > 0 || executing.size > 0 || activation.busy?.() === true
    await send({ method: '_capri/scheduleState', params: { active: busy, targets, committed } })
  }
  const update = committed => { changes = changes.then(() => refresh(committed)).catch(error => ctx.logger.warn(error.message)) }
  activation = ctx.get('sessionController') ?? activationProvider(ctx, config, update)
  scheduleScope = ctx.get('sessionController') ? ctx : ctx.isolate('sessionController')
  if (scheduleScope !== ctx) scheduleScope.provide('sessionController', activation)
  ctx.on('schedule/changed', () => update())
  ctx.on('agent/disposed', ({ agent }) => { if (executing.delete(agent)) update() })
  ctx.on('agent/inbox/claimed', ({ agent, message, turn }) => {
    const source = message.source
    const viewer = source?.kind === 'user' && source.principal?.kind === 'share-viewer'
    if (!viewer && source?.kind !== 'schedule' && !(source?.kind === 'agent-message' && source.form === 'relay')) return
    const content = message.content.filter(block => (block.type === 'text' && block.text) || block.type === 'image' || block.type === 'file')
    if (!content.length) return
    if (source.kind === 'schedule') {
      const text = content.find(block => block.type === 'text')?.text
      if (!text || text.startsWith('[SCHEDULE CHANGE]')) return
    }
    // Viewer messages are committed as ordinary user input in native history.
    const id = viewer ? message.id : 'dsh-delivery-' + message.id
    if (nativeTurns.get(agent)?.turn !== turn) nativeTurns.set(agent, { id, turn })
    executing.add(agent)
    update()
    void send({ method: '_capri/delivery', params: { sessionId: agent.id, id, content } }).catch(() => {})
  })
  ctx.on('session/event', (session, event) => {
    if (event.type !== 'turn/end') return
    const agent = ctx.agents.get(session.id)
    const pending = nativeTurns.get(agent)
    if (!pending || pending.turn !== event.data.turn) return
    nativeTurns.delete(agent)
    // ACP projects the assistant message on its own ordered microtask chain.
    const reason = event.data.reason
    setImmediate(() => {
      if (!nativeTurns.has(agent)) executing.delete(agent)
      void send({ method: '_capri/deliveryEnd', params: { sessionId: session.id, id: pending.id,
        error: reason.kind === 'error' ? reason.error?.message : undefined, cancelled: reason.kind === 'cancelled' } }).catch(() => {})
      update()
    })
  })
  let starting
  ensureSchedule = async () => {
    if (!starting) starting = (async () => {
      if (!scheduleScope.get('schedule')) await mount(scheduleScope, 'dsh-schedule')
    })().catch(error => { starting = undefined; throw error })
    await starting
    update()
    await changes
    return service(scheduleScope, 'schedule')
  }
  return ensureSchedule
}

function timing(input) {
  const kind = input.kind
  const seconds = Number(input.seconds)
  const time_zone = input.timeZone ?? Intl.DateTimeFormat().resolvedOptions().timeZone
  const time = input.time?.length === 5 ? input.time + ':00' : input.time
  switch (kind) {
    case 'after': return { kind, after_seconds: seconds }
    case 'every': return { kind, every_seconds: seconds }
    case 'at': return { kind, at: input.at ?? { date: input.date, time, time_zone } }
    case 'daily': return { kind, daily: { time, time_zone } }
    case 'weekly': return { kind, weekly: { time, time_zone, weekdays: input.weekdays } }
    case 'cron': return { kind, cron: { expression: required(input.expression, 'Cron 表达式'), time_zone } }
    case 'rrule': return { kind, rrule: required(input.rrule, 'RRULE') }
    default: throw new Error('未知的日程类型')
  }
}

async function target(ctx, agent, input) {
  switch (input.target ?? 'current') {
    case 'current': return { kind: 'session', sessionId: agent.id }
    case 'session': {
      const id = required(input.destination, '目标会话 ID')
      await ordinarySession(ctx, id)
      return { kind: 'session', sessionId: id }
    }
    case 'new': case 'new_once':
      if (input.agentPreset) await service(ctx, 'agentPresets').resolve(input.agentPreset)
      return { kind: input.target, create: { cwd: agent.session.header.cwd, agentPreset: input.agentPreset } }
    default: throw new Error('未知的投递目标')
  }
}

export async function presetScheduled(id) {
  const tasks = await scheduleScope?.get('schedule')?.catalog() ?? []
  return tasks.some(task => task.target.create?.agentPreset === id)
}

export async function schedule(ctx, agent, input, write) {
  const api = await ensureSchedule()
  const result = await scheduleOperation(ctx, agent, api, input, write)
  // Publish the updated lease before acknowledging a change to the Host.
  if (write) await ensureSchedule()
  return result
}

async function scheduleOperation(ctx, agent, api, input, write) {
  // Public Capri IDs are opaque. Match native targets before returning rows.
  const current = task => task.target?.kind === 'session' && task.target.sessionId === agent.id
  if (input.currentOnly && !write && input.action === 'list') {
    const items = (await api.catalog()).filter(current)
    return { items, currentOnly: true, total: items.length }
  }
  if (!write && input.action === 'list') return api.list({ limit: input.limit, offset: input.offset, active: input.active })
  if (write && input.action === 'create') {
    const request = { title: required(input.title, '日程名称'), prompt: required(input.prompt, '提示'),
      timing: timing(input), target: await target(ctx, agent, input) }
    return api.create(request, agent.id)
  }
  if (write && input.action === 'clear') return api.deleteInactive()
  const id = required(input.id, '日程 ID')
  if (input.currentOnly && !current(await api.view({ id }))) throw new Error('日程已变更，请刷新当前会话')
  if (!write) {
    if (input.action === 'view') return api.view({ id })
    if (input.action === 'history') return api.history({ id, limit: input.limit ?? 20, before: input.before })
    throw new Error('未知的日程查询')
  }
  const expectedUpdatedAt = input.expectedUpdatedAt
  if (input.action === 'run') return api.run({ id }, AbortSignal.timeout(20000))
  if (input.action === 'delete') return api.edit({ action: 'delete', id, expectedUpdatedAt }, agent.id)
  if (input.action === 'update') {
    const patch = {}
    for (const key of ['title', 'prompt', 'active']) if (input[key] !== undefined) patch[key] = input[key]
    if (input.kind) patch.timing = timing(input)
    else if (input.timing) patch.timing = timing(record(input.timing))
    if (input.target) patch.target = await target(ctx, agent, input)
    return api.edit({ action: 'update', id, expectedUpdatedAt, patch }, agent.id)
  }
  throw new Error('未知的日程操作')
}

export async function ordinarySession(ctx, id) {
  const header = ctx.agents.get(id)?.session.header ?? (await ctx.sessionPersistence.stat(id))?.header
  const registry = service(ctx, 'workspaceRegistry')
  if (!header || ['subagent', 'side'].includes(header.origin) || registry.archivedSessionIds.includes(id)) throw new Error('目标会话不可用')
  return header
}

export async function relay(ctx, agent, input) {
  const id = required(input.destination, '目标会话 ID')
  if (id === agent.id) throw new Error('请选择另一个会话')
  await ordinarySession(ctx, id)
  if (!scoped(ctx, agent, 'tools').get('session_send_message', agent)) await mount(scheduleScope, 'dsh-tool-session-control')
  return runTool(ctx, agent, 'session_send_message', { session_id: id, message: required(input.text, '消息') }, AbortSignal.timeout(20000))
}

export async function sideAgent(id) {
  const found = await activation.resolveAgent(id)
  if (found.error) throw found.error
  return found.agent
}

export async function settleSide(id) {
  await activation?.settle?.(id)
}
