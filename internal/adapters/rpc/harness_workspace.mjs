import { randomUUID } from 'node:crypto'
import { createReadStream } from 'node:fs'
import { stat } from 'node:fs/promises'
import { resolve } from 'node:path'
import { Readable } from 'node:stream'
import { moduleFor, mount, page, required, service } from './harness_services.mjs'
import { relay, settleSide, sideAgent } from './harness_automation.mjs'

function view(row) {
  const { id, title, path, sessionIds, createdAt, updatedAt } = row
  return { id, title, path, sessionIds, createdAt, updatedAt }
}

async function importArchive(ctx, agent, row, input) {
  const path = resolve(agent.session.header.cwd, required(input.path, 'ZIP 路径'))
  const file = await stat(path)
  if (!file.isFile() || !path.toLowerCase().endsWith('.zip')) throw new Error('请选择 DeepSeek 导出的 ZIP 文件')
  // Use the native streaming upload handler in process. Its importer owns
  // staging, validation, deduplication, attachment storage and cleanup.
  if (!ctx.get('connection')) await mount(ctx.isolate('webServer'), 'dsh-client-connection')
  if (!ctx.get('deepseekChatImport')) await mount(ctx, 'dsh-deepseek-chat-import')
  const api = service(ctx, 'connection').createSharedFetchHandler('/api')
  const url = new URL('http://localhost/api/deepseek-chat-import/archive')
  url.searchParams.set('workspaceId', row.id)
  const data = createReadStream(path)
  try {
    const request = new Request(url, { method: 'POST', headers: { 'content-type': 'application/octet-stream' },
      body: Readable.toWeb(data), duplex: 'half', signal: AbortSignal.timeout(110000) })
    const res = await api.fetch(request, { principal: { kind: 'owner' } })
    const text = await res.text()
    if (!res.ok) throw new Error(text.slice(0, 500))
    const outcome = JSON.parse(text.trimEnd().split('\n').at(-1)).outcome
    if (!outcome?.ok) throw new Error(outcome?.error?.message ?? '导入失败')
    return outcome.value
  } finally { data.destroy() }
}

export async function workspace(ctx, agent, input, write) {
  const registry = service(ctx, 'workspaceRegistry')
  const query = service(ctx, 'sessionQuery')
  const sessionId = agent.id
  const signal = AbortSignal.timeout(21000)
  if (!write) {
    switch (input.action) {
      case 'list': return { sessionId, workspaces: registry.list().map(view), pinned: registry.pinnedSessionIds }
      case 'sessions': {
        const archived = new Set(registry.archivedSessionIds)
        const rows = (await query.listSessions(signal)).filter(({ header }) =>
          header.cwd && !['side', 'subagent'].includes(header.origin) && !archived.has(header.id) &&
          (!input.scope || header.id !== sessionId) &&
          (input.scope !== 'workspace' || header.cwd === agent.session.header.cwd))
        const result = page(rows, input)
        // Fold titles for this page only, without activating any recipient.
        const titles = await query.readTitleSnapshots(result.items.map(({ header }) => header.id), signal)
        result.items = result.items.map(({ header, live }, index) => ({
          id: header.id, cwd: header.cwd, createdAt: header.createdAt, live,
          title: titles[index]?.value?.title?.title,
        }))
        return result
      }
      case 'lineage': return query.traceSession(sessionId, signal)
      case 'trace': return query.traceEvent({ sessionId, seq: input.seq }, signal)
      case 'event': return query.readEvent({ sessionId, seq: input.seq, before: input.before, after: input.after }, signal)
      case 'events': return page((await query.listEvents(sessionId)).reverse(), input)
      case 'surface': return page((await query.readSurface(sessionId)).events.reverse(), input)
      case 'search': return query.searchEvents({ sessionId, query: required(input.query, '搜索词'), filters: input.filters,
        cursor: input.cursor, limit: input.limit }, { signal })
      case 'inbox': return { nextTurn: agent.inbox.nextTurn, nextStep: agent.inbox.nextStep }
      default: throw new Error('未知的工作区查询')
    }
  }
  switch (input.action) {
    case 'create': return view(await registry.create(agent.session.header.cwd, input.title))
    case 'pin': await registry.pinSession(sessionId); return { pinned: true }
    case 'unpin': await registry.unpinSession(sessionId); return { pinned: false }
    case 'relay': return relay(ctx, agent, input)
  }
  const row = registry.get(required(input.id, '工作区 ID'))
  if (!row) throw new Error('找不到此工作区')
  switch (input.action) {
    case 'rename': await row.setTitle(required(input.title, '标题')); break
    case 'attach': await row.attachSession(sessionId); break
    case 'detach': await row.detachSession(sessionId); break
    case 'move': await row.insertSessionBefore(sessionId, input.beforeId); break
    case 'order': return registry.insertBefore(row.id, input.beforeId)
    case 'remove': return { removed: await registry.delete(row.id) }
    case 'import': return importArchive(ctx, agent, row, input)
    default: throw new Error('未知的工作区操作')
  }
  return view(row)
}

async function createSide(ctx, agent, input) {
  const session = agent.session
  const id = randomUUID()
  const model = agent.model.current()
  const meta = { origin: 'side', parentSession: agent.id, cwd: session.header.cwd }
  const events = await session.readEvents()
  const at = input.atSeq ?? events.findLast(event => event.type === 'turn/end')?.seq
  if (at !== undefined && (!Number.isSafeInteger(at) || at < 0 || events[at]?.seq !== at)) throw new Error('找不到分支位置')
  await ctx.sessions.flush(session)
  const permissions = service(ctx, 'permissionPresets')
  const options = { agentOptions: model, setup(_scope, child) {
    for (const item of child.inbox.nextTurn) child.inbox.remove(item.id)
    child.model.select(model)
    permissions.set(child.session, permissions.current(session))
  } }
  const handle = at === undefined
    ? await ctx.agents.create({ ...options, sessionId: id, meta })
    : await ctx.agents.createFromData(await session.readonlyView().fork(id, { at, meta }), { ...options, mode: 'create' })
  try {
    const child = handle.agent.session
    if (child.header.parentSession !== agent.id || child.header.origin !== 'side') throw new Error('未能确认旁路对话归属')
    if (input.title) ctx.get('sessionTitle')?.rename(child, input.title)
    await ctx.sessions.flush(child)
    return { id, parent: agent.id, inherited: child.inheritedEventCount }
  } finally { await handle.dispose() }
}

async function readSideSession(query, id) {
  try {
    return await query.readSession(id)
  } catch {
    await settleSide(id)
    return query.readSession(id)
  }
}

export async function sidechat(ctx, agent, input, write) {
  const query = service(ctx, 'sessionQuery')
  const child = row => row?.origin === 'side' && row.parentSession === agent.id
  if (agent.session.header.origin === 'side') throw new Error('旁路对话不能嵌套')
  if (!write && input.action === 'list') {
    const rows = (await query.listSessions()).filter(row => child(row.header))
    return Promise.all(rows.map(async ({ header, live }) => {
      await settleSide(header.id)
      return { id: header.id, live, title: await query.readTitle(header.id), createdAt: header.createdAt }
    }))
  }
  if (write && input.action === 'create') {
    const created = await createSide(ctx, agent, input)
    if (!input.text) return created
    try {
      const sent = await sendSide(ctx, created.id, input)
      return { ...created, ...sent }
    } catch (error) {
      return { ...created, error: '旁路对话已创建，发送失败：' + error.message }
    }
  }
  const id = required(input.id, '旁路对话 ID')
  await settleSide(id)
  const active = ctx.agents.get(id)
  if (!child(active?.session.header ?? (await ctx.sessionPersistence.stat(id))?.header)) throw new Error('当前会话没有该旁路对话')
  if (!write && input.action === 'read') {
    const { events, inheritedEventCount } = await readSideSession(query, id)
    const log = events.slice(inheritedEventCount).filter(event => {
      if (!input.visibleOnly) return ['user/message', 'assistant/message', 'turn/end', 'tool/result'].includes(event.type)
      if (event.type === 'user/message') return event.data.source?.kind === 'user'
      return event.type === 'assistant/message' || event.type === 'turn/end'
    })
    return { id, status: ctx.agents.get(id)?.status ?? 'idle', ...page(log.reverse(), input) }
  }
  if (write && input.action === 'cancel') {
    if (!active || active.status === 'idle') return { id, cancelled: false }
    active.cancel({ kind: 'user' })
    return { id, cancelled: true }
  }
  if (write && input.action === 'send') return sendSide(ctx, id, input)
  throw new Error('未知的旁路对话操作')
}

async function sendSide(ctx, id, input) {
  const text = required(input.text, '内容')
  const { createUserMessage } = await moduleFor(ctx, 'dsh-llm')
  const next = await sideAgent(id)
  const message = createUserMessage({ content: [{ type: 'text', text }], source: { kind: 'user' } })
  if (input.steer && next.status !== 'idle') next.steer(message)
  else next.followup(message)
  await ctx.sessions.flush(next.session)
  return { id, messageId: message.id, status: next.status }
}
