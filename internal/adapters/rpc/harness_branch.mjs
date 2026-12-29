import { randomUUID } from 'node:crypto'
import { realpath } from 'node:fs/promises'
import { scoped } from './harness_services.mjs'

// A DSH turn can contain injected notices, goal continuations and several
// user messages. Like replay, use the first real user message per turn.
function points(events) {
  const rows = []
  let turn
  for (const event of events) {
    if (event.type === 'turn/start') turn = { id: event.data.turn }
    if (!turn) continue
    if (!turn.prompt && event.type === 'user/message' && event.data.source?.kind === 'user' && event.data.id) {
      const text = event.data.content.filter(block => block.type === 'text').map(block => block.text).join('\n')
      turn.prompt = { id: event.data.id, text: [...text.trim()].slice(0, 180).join('') }
    }
    if (event.type === 'turn/end' && event.data.turn === turn.id) {
      if (turn.prompt) rows.push({ ...turn.prompt, at: event.seq })
      turn = undefined
    }
  }
  return rows
}

async function checkSource(header, sessionId, cwd) {
  if (header.id !== sessionId || ['side', 'subagent'].includes(header.origin) ||
      !cwd || !header.cwd || (header.cwd !== cwd && await realpath(header.cwd) !== await realpath(cwd))) {
    throw new Error('会话或工作区已切换')
  }
}

export async function cloneArchive(ctx, { sessionId, cwd }) {
  const source = await ctx.get('sessionQuery').observeSession(sessionId)
  try {
    const { header, data, events } = source
    await checkSource(header, sessionId, cwd)
    if (source.source !== 'prepared') throw new Error('无法读取会话快照')
    // Follow DSH's completed-prefix rule, keeping saved settings after a
    // turn but leaving queued messages and unfinished work with the writer.
    let at = events.findLast(event => event.type === 'turn/end')?.seq
    if (at === undefined) throw new Error('请等第一轮对话结束后再创建分支')
    for (const event of events.slice(at + 1)) {
      if (event.type === 'turn/start' || event.type === 'agent/inbox/spliced' ||
          (event.type === 'user/message' && event.surfaceOp === 'append')) break
      at = event.seq
    }
    const meta = header.agentPreset ? { agentPreset: header.agentPreset } : {}
    const child = await data.fork(randomUUID(), { at, meta })
    await child.close()
    return storedBranch(ctx, sessionId, child.header.id, cwd)
  } finally {
    source[Symbol.dispose]()
  }
}

export async function branch(ctx, agent, params) {
  const { sessionId, cwd, action } = params
  const session = agent.session
  await checkSource(session.header, sessionId, cwd)
  if (agent.id !== sessionId || session.id !== sessionId ||
      ctx.agents.get(sessionId) !== agent) throw new Error('会话或工作区已切换')
  const titles = ctx.get('sessionTitle')
  if (action === 'rename') {
    const { title } = titles.rename(session, params.title)
    await ctx.sessions.flush(session)
    return { sessionId, title }
  }
  const data = session.readonlyView()
  const events = await data.readEvents()
  const items = points(events)
  if (action === 'list') return { sessionId, items }
  if (action !== 'clone' && action !== 'fork') throw new Error('未知的分支操作')
  const at = action === 'clone' ? events.at(-1)?.seq : items.find(row => row.id === params.promptId)?.at
  if (at === undefined) throw new Error('未找到分支位置')
  const permissions = ctx.get('permissionPresets')
  const permission = permissions.current(session)
  const plan = scoped(ctx, agent, 'planMode')
  const mode = plan?.get(agent)
  const model = agent.model.current()
  if (!model || !permissions.catalog().options.some(option => option.value === permission)) {
    throw new Error('无法继承当前模型或权限预设')
  }
  // The backing store checks the parent's persisted prefix. Flush existing
  // events before taking the cut, then reject changes during the checkpoint.
  await ctx.sessions.flush(session)
  if (ctx.agents.get(sessionId) !== agent || agent.status !== 'idle' || data.seq !== events.length ||
      agent.inbox.nextTurn.length || agent.inbox.nextStep.some(item => item.source.kind === 'user')) {
    throw new Error('会话正在更新，请重试')
  }
  const id = randomUUID()
  const meta = session.header.agentPreset ? { agentPreset: session.header.agentPreset } : {}
  const child = await data.fork(id, { at, meta })
  // Install current controls before the new agent can process inherited
  // work. Remove old pending input but retain native notices, such as the
  // plan-mode change already waiting for the next model step.
  const handle = await ctx.agents.createFromData(child, {
    mode: 'create', agentOptions: model,
    setup(_scope, next) {
      for (const item of next.inbox.nextTurn) next.inbox.remove(item.id)
      for (const item of next.inbox.nextStep) {
        if (item.source.kind === 'user') next.inbox.remove(item.id)
      }
      next.model.select(model)
      permissions.set(next.session, permission)
      if (mode) plan.set(next, mode.pending ?? mode.active)
    },
  })
  let title
  try {
    const next = handle.agent
    if (next.id !== id || next.session.header.cwd !== session.header.cwd ||
        !next.session.header.isSeeded || next.session.readonlyView().inheritedEventCount !== at + 1 ||
        permissions.current(next.session) !== permission) throw new Error('无法核对分支会话')
    await ctx.sessions.flush(next.session)
    title = titles?.get(next.session)?.title
  } finally {
    // ACP session/resume requires the child to be detached from the registry.
    await handle.dispose()
  }
  return storedBranch(ctx, sessionId, id, cwd, title)
}

async function storedBranch(ctx, sessionId, id, cwd, title) {
  const stored = await ctx.sessionPersistence.stat(id)
  if (!stored?.header.isSeeded) {
    throw new Error('分支会话未持久化')
  }
  await checkSource(stored.header, id, cwd)
  return { sessionId, childId: id, cwd, title, created: stored.header.createdAt }
}
