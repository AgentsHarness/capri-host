import { randomUUID } from 'node:crypto'

// A run ID addresses one activation, not the durable child session. A later
// activation of the same child must not inherit a stale cancel or message.
const attached = new WeakMap()
const prefix = '_capri/activity/'
const logLimit = 256 * 1024

function current(ctx, agent, id) {
  return !!id && agent?.id === id && agent.session.header.id === id &&
    agent.session.header.origin !== 'subagent' && ctx.agents.get(id) === agent
}

function task(job) {
  const running = job.status === 'running' || job.status === 'stopping'
  const shell = job.kind === 'bash' || job.kind === 'pwsh'
  return {
    sessionId: job.owner, taskId: job.id,
    command: shell ? job.label : undefined,
    description: shell ? job.progress : job.label,
    running,
    failed: !running && (job.status === 'failed' || job.status === 'killed' || !!job.exitCode),
  }
}

function log(jobs, job) {
  // read() advances the model cursor and can trim settled output. readAt()
  // returns overlapping whole chunks, so also bound a single large chunk.
  const from = Math.max(0, job.output.total - logLimit)
  const read = jobs.readAt(job.id, from, job.owner)
  const bytes = Buffer.from(read.chunks.map(chunk => chunk.text).join(''))
  let offset = Math.max(0, bytes.length - logLimit)
  while ((bytes[offset] & 0xc0) === 0x80) offset++
  const row = task(job)
  return {
    ...row, output: bytes.toString('utf8', offset),
    truncated: from > 0 || read.lossy || read.chunks.some(chunk => chunk.gapBefore),
  }
}

function jobAction(jobs, sessionId, method, params) {
  if (!jobs) return { unsupported: true }
  // DSH's caller-scoped list also includes unowned jobs. Never read, stop
  // or forward output from that shared bucket, even with a known job ID.
  const owned = jobs.list(sessionId).filter(job => job.owner === sessionId && job.id)
  if (method === 'taskList') return { items: owned.map(task) }
  const taskId = params.taskId
  const job = owned.find(item => item.id === taskId)
  if (method === 'taskOutput') return job ? log(jobs, job) : { missing: true }
  if (!job) return { taskId, outcome: 'not_found' }
  const result = jobs.kill(taskId, sessionId, params.source || undefined)
  if (result === 'requested') return { taskId, outcome: 'killed' }
  if (result === 'already-finished') return { taskId, outcome: 'already_exited' }
  throw new Error('DSH 未确认停止任务')
}

function directChild(ctx, agent, id) {
  const child = ctx.agents.get(id)
  const header = child?.session.header
  return child?.id === id && header?.id === id && header.origin === 'subagent' &&
    header.parentSession === agent.id ? child : undefined
}

function catalog(ctx, agent) {
  // Only project this parent's direct catalog. A recursive listing may open
  // observations for descendants or read unrelated stored sessions.
  const projections = ctx.get('sessionProjections')
  return projections?.getProjections(agent.session, ['subagentCatalog']).values.subagentCatalog ?? []
}

function subagent(run, entry) {
  return {
    parentSessionId: run.parentSessionId, subagentId: run.runId,
    subagentType: run.provider, description: entry?.label || entry?.name,
    startedAtEpochMs: run.startedAt,
  }
}

function promptPart(part) {
  if (part?.type === 'text' && typeof part.text === 'string') return { type: 'text', text: part.text }
  if (part?.type === 'image' && typeof part.data === 'string') {
    const mediaType = part.mediaType ?? part.mimeType
    if (typeof mediaType === 'string') return { type: 'image', data: part.data, mediaType }
  }
  throw new Error('DSH 子代理仅支持文本和图片')
}

async function subagentAction(ctx, agent, method, params) {
  const service = ctx.get('subagents')
  const state = attached.get(agent)
  if (!service || !state) return { unsupported: true }
  if (method === 'subagentList') {
    const entries = new Map(catalog(ctx, agent).map(item => [item.id, item]))
    const items = []
    for (const run of state.runs.values()) {
      items.push(subagent(run, entries.get(run.id)))
    }
    return { items }
  }
  const subagentId = params.subagentId
  const run = state.runs.get(subagentId)
  if (!run || (run.local && directChild(ctx, agent, run.id) !== run.child)) return { missing: true }
  if (method === 'subagentCancel') {
    service.interrupt(run.id, { kind: 'ancestor', agent })
    return { subagentId, accepted: true }
  }
  // The user prompt API can cold-resume a child. Admit only an existing,
  // live activation that this exact parent has catalogued as continuable.
  if (!run.local || !catalog(ctx, agent).some(item => item.id === run.id && item.mode === 'continuable')) {
    return { unsupported: true }
  }
  if (!Array.isArray(params.content) || !params.content.length) throw new Error('子代理消息为空')
  const signals = [state.controller.signal, run.controller.signal]
  if (params.timeoutMs !== undefined) signals.push(AbortSignal.timeout(params.timeoutMs))
  const receipt = await service.prompt({
    requestId: randomUUID(), childSessionId: run.id, delivery: params.queue ? 'queue' : 'steer',
    content: params.content.map(promptPart),
  }, AbortSignal.any(signals))
  return { subagentId, messageId: receipt.messageId }
}

export async function activity(ctx, agent, method, params) {
  const sessionId = params.sessionId
  if (!current(ctx, agent, sessionId)) throw new Error('会话不可用')
  if (!method.startsWith(prefix)) throw new Error('不支持的活动操作')
  const action = method.slice(prefix.length)
  let result
  switch (action) {
    case 'taskList': case 'taskOutput': case 'taskKill':
      result = jobAction(ctx.get('jobs'), sessionId, action, params)
      break
    case 'subagentList': case 'subagentCancel': case 'subagentMessage':
      result = await subagentAction(ctx, agent, action, params)
      break
    default: throw new Error('不支持的活动操作')
  }
  return { sessionId, ...result }
}

export function watchActivity(ctx, send) {
  const emit = (event, params) => {
    // A closed pipe must not reject an already committed DSH lifecycle edge.
    void Promise.resolve(send({ method: prefix + event, params })).catch(() => {})
  }
  ctx.on('agent/created', ({ agent }) => {
    if (!current(ctx, agent, agent.id) || attached.has(agent)) return
    const unsubscribe = ctx.get('jobs')?.events.subscribe({ owner: agent.id }, event => {
      if (event.type !== 'registered' && event.type !== 'settled') return
      if (event.job.owner !== agent.id || !current(ctx, agent, agent.id)) return
      emit(event.type === 'registered' ? 'task_backgrounded' : 'task_completed', task(event.job))
    })
    attached.set(agent, { runs: new Map(), controller: new AbortController(), unsubscribe })
  })
  ctx.on('agent/disposed', ({ agent }) => {
    const state = attached.get(agent)
    if (!state) return
    attached.delete(agent)
    state.controller.abort()
    state.unsubscribe?.()
  })
  ctx.on('subagent/start', info => {
    const parent = ctx.agents.get(info.parentSessionId)
    const state = attached.get(parent)
    if (!state || !info.runId || !info.id || info.id === parent.id || state.runs.has(info.runId)) return
    const child = info.local ? directChild(ctx, parent, info.id) : undefined
    if (info.local && !child) return
    // DSH publishes start before writing a new child's catalog entry.
    const run = { ...info, child, startedAt: Date.now(), controller: new AbortController() }
    state.runs.set(info.runId, run)
    emit('subagent_spawned', { sessionId: parent.id, ...subagent(run) })
  })
  ctx.on('subagent/end', info => {
    const parent = ctx.agents.get(info.parentSessionId)
    const state = attached.get(parent)
    const run = state?.runs.get(info.runId)
    if (!run || run.id !== info.id) return
    state.runs.delete(info.runId)
    run.controller.abort()
    const status = info.stopReason === 'completed' ? 'completed' : info.stopReason === 'aborted' ? 'cancelled' : 'failed'
    emit('subagent_finished', {
      sessionId: parent.id, ...subagent(run), status, durationMs: Math.max(0, Date.now() - run.startedAt),
    })
  })
}
