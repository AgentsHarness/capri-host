import { randomUUID } from 'node:crypto'
import { scoped } from './harness_services.mjs'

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

function jobAction(jobs, agent, method, params) {
  if (!jobs) return { unsupported: true }
  const sessionId = agent.id
  const state = attached.get(agent)
  // DSH's caller-scoped list also includes unowned jobs. Never read, stop
  // or forward output from that shared bucket, even with a known job ID.
  const owned = jobs.list(sessionId).filter(job => job.owner === sessionId && state?.tasks.has(job.id))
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

function subagent(run, entry = run.entry) {
  return {
    parentSessionId: run.parentSessionId, subagentId: run.runId,
    subagentType: run.provider, description: entry?.label || entry?.name,
    taskPreview: run.prompt || entry?.label,
    canMessage: !!run.local && entry?.mode === 'continuable',
    startedAtEpochMs: run.startedAt,
  }
}

function textBlocks(blocks) {
  if (!Array.isArray(blocks)) return ''
  return blocks.filter(block => block?.type === 'text' && typeof block.text === 'string')
    .map(block => block.text).join('\n')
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
      result = jobAction(ctx.get('jobs'), agent, action, params)
      break
    case 'subagentList': case 'subagentCancel': case 'subagentMessage':
      result = await subagentAction(ctx, agent, action, params)
      break
    default: throw new Error('不支持的活动操作')
  }
  return { sessionId, ...result }
}

// PTYs can exit on their own without another management call. Only keep a
// timer while one is running, and release the Host's lease on the last exit.
export function refreshResources(agent) {
  attached.get(agent)?.refresh()
}

export function shareLifetime(agent, expires) {
  const state = attached.get(agent)
  if (!state) return
  state.shareUntil = expires
  state.refresh()
}

function watchJobs(ctx, agent, state, emit, send) {
  const jobs = ctx.get('jobs')
  if (!jobs) return
  const pending = new Map()
  const background = new Set()
  const running = new Set()
  for (const job of jobs.list(agent.id)) {
    if (job.owner === agent.id && job.id && !job.toolCall?.callId) state.tasks.add(job.id)
  }
  function expose(job) {
    if (running.has(job.id)) return
    const row = task(job)
    state.tasks.add(job.id)
    if (row.running) running.add(job.id)
    emit('task_backgrounded', { ...row, running: true, failed: false })
    if (!row.running) emit('task_completed', row)
  }
  function release(id) {
    clearTimeout(pending.get(id)?.timer)
    pending.delete(id)
  }
  state.call = data => {
    let args = data.arguments
    if (typeof args === 'string') {
      try { args = JSON.parse(args) } catch { return }
    }
    if (args?.run_in_background === true) background.add(data.callId)
  }
  state.register = (id, callId) => {
    if (!id || !callId || background.has(callId)) return
    state.tasks.delete(id)
    pending.set(id, { callId })
  }
  state.finish = (callId, value) => {
    background.delete(callId)
    for (const [id, entry] of pending) {
      if (entry.callId !== callId) continue
      if (entry.job && value?.jobId === id && (value.kind === 'promoted' || value.kind === 'background')) expose(entry.job)
      release(id)
    }
  }
  const unsubscribe = jobs.events.subscribe({ owner: agent.id }, event => {
    if (!current(ctx, agent, agent.id)) return
    if (event.type === 'output') {
      const entry = pending.get(event.id)
      if (!entry?.job || event.owner !== agent.id || !event.total) return
      if (entry.job.kind !== 'bash' && entry.job.kind !== 'pwsh') return
      entry.total = event.total
      if (entry.timer) return
      entry.timer = setTimeout(() => {
        entry.timer = undefined
        const job = entry.job
        if (!current(ctx, agent, agent.id) || !task(job).running) return
        let snapshot
        try { snapshot = log(jobs, { ...job, output: { total: entry.total } }) } catch { return }
        const update = { sessionUpdate: 'tool_call_update', toolCallId: entry.callId,
          title: job.kind, status: 'in_progress', transient: true,
          content: [{ type: 'content', content: { type: 'text', text: snapshot.output } }] }
        void Promise.resolve(send({ method: 'session/update', params: { sessionId: agent.id, update } })).catch(() => {})
      }, 80)
      return
    }
    const job = event.job
    if (job?.owner !== agent.id || !job.id) return
    if (event.type === 'removed') {
      release(job.id)
      state.tasks.delete(job.id)
      running.delete(job.id)
      return
    }
    if (event.type === 'registered') {
      state.register(job.id, job.toolCall?.callId)
      const entry = pending.get(job.id)
      if (entry) entry.job = job
      else expose(job)
    } else if (event.type === 'settled') {
      const entry = pending.get(job.id)
      if (entry) entry.job = job
      if (running.delete(job.id)) emit('task_completed', task(job))
    } else return
    state.refresh()
  })
  state.unsubscribe = () => {
    unsubscribe()
    for (const id of pending.keys()) release(id)
  }
}

export function watchActivity(ctx, send) {
  const emit = (event, params) => {
    // A closed pipe must not reject an already committed DSH lifecycle edge.
    void Promise.resolve(send({ method: prefix + event, params })).catch(() => {})
  }
  ctx.on('agent/created', ({ agent }) => {
    if (!current(ctx, agent, agent.id) || attached.has(agent)) return
    const state = { runs: new Map(), tasks: new Set(), controller: new AbortController(), busy: false }
    const poll = needed => {
      if (needed && !state.timer) {
        state.timer = setInterval(state.refresh, 4000)
        state.timer.unref()
      } else if (!needed && state.timer) {
        clearInterval(state.timer)
        state.timer = undefined
      }
    }
    state.refresh = () => {
      if (attached.get(agent) !== state) return
      let busy
      try {
        const pty = scoped(ctx, agent, 'terminals')?.list(agent).some(row => row.status.kind === 'running')
        const panel = ctx.get('terminalController')?.list(agent.id).some(row => row.state === 'running')
        const jobs = ctx.get('jobs')?.list(agent.id).some(row => row.owner === agent.id && task(row).running)
        const sharing = state.shareUntil > Date.now()
        poll(pty || panel || (sharing && Number.isFinite(state.shareUntil)))
        busy = !!(pty || panel || jobs || state.runs.size || sharing)
      } catch {
        // Optional services can be replaced during a plugin reload. Keep
        // the previous lease until a complete inventory is available.
        poll(true)
        return
      }
      if (busy === state.busy) return
      state.busy = busy
      emit('resources', { sessionId: agent.id, busy })
    }
    attached.set(agent, state)
    watchJobs(ctx, agent, state, emit, send)
  })
  ctx.on('tools/result', (exec, result) => {
    attached.get(exec.agent)?.finish?.(exec.callId, result.value)
  })
  ctx.on('session/event', (session, event) => {
    if (event.type === 'job/registered' || event.type === 'tool/call' || event.type === 'tool/result') {
      const agent = ctx.agents.get(session.id)
      if (agent?.session !== session) return
      const state = attached.get(agent)
      if (event.type === 'job/registered') state?.register?.(event.data.jobId, event.data.toolCall?.callId)
      else if (event.type === 'tool/call') state?.call?.(event.data)
      else {
        state?.finish?.(event.data.message?.toolCallId)
        refreshResources(agent)
      }
      return
    }
    // DSH publishes the catalog entry after start. Only take the initial
    // task from this live, direct activation, never replay child history.
    const catalogued = event.type === 'subagent/catalog'
    if (!catalogued && (event.type !== 'user/message' || session.header.origin !== 'subagent')) return
    const parent = ctx.agents.get(catalogued ? session.id : session.header.parentSession)
    const state = attached.get(parent)
    if (!state || (catalogued && session !== parent.session)) return
    for (const run of state.runs.values()) {
      if (catalogued) {
        if (event.data.childId !== run.id) continue
        run.entry = event.data
      } else {
        if (!run.local || run.prompt || run.child.session !== session || directChild(ctx, parent, run.id) !== run.child) continue
        const { source, content } = event.data
        if (source?.kind !== 'agent-message' || source.senderSessionId !== parent.id || !Array.isArray(content)) continue
        // The relay wraps the actual task between an attribution block and
        // optional delivery instructions. Only preview the delegated text.
        run.prompt = textBlocks(content.slice(1, 2)).slice(0, 1024)
        if (!run.prompt) continue
      }
      emit('subagent_progress', { sessionId: parent.id, ...subagent(run) })
    }
  })
  ctx.on('agent/disposed', ({ agent }) => {
    const state = attached.get(agent)
    if (!state) return
    attached.delete(agent)
    clearInterval(state.timer)
    state.controller.abort()
    state.unsubscribe?.()
  })
  ctx.on('subagent/start', info => {
    const parent = ctx.agents.get(info.parentSessionId)
    const state = attached.get(parent)
    if (!state || !info.runId || !info.id || info.id === parent.id || state.runs.has(info.runId)) return
    const child = info.local ? directChild(ctx, parent, info.id) : undefined
    if (info.local && !child) return
    const entry = catalog(ctx, parent).find(item => item.id === info.id)
    const run = { ...info, child, entry, startedAt: Date.now(), controller: new AbortController() }
    state.runs.set(info.runId, run)
    state.refresh()
    emit('subagent_spawned', { sessionId: parent.id, ...subagent(run) })
  })
  ctx.on('subagent/end', info => {
    const parent = ctx.agents.get(info.parentSessionId)
    const state = attached.get(parent)
    const run = state?.runs.get(info.runId)
    if (!run || run.id !== info.id) return
    state.runs.delete(info.runId)
    state.refresh()
    run.controller.abort()
    const status = info.stopReason === 'completed' ? 'completed' : info.stopReason === 'aborted' ? 'cancelled' : 'failed'
    emit('subagent_finished', {
      sessionId: parent.id, ...subagent(run), status, durationMs: Math.max(0, Date.now() - run.startedAt),
      output: textBlocks(info.lastAssistantMessage),
    })
  })
}
