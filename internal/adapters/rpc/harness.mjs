// DSH owns the ACP transport and session lifecycle. Use its stream option
// to expose native services that ACP v1 doesn't carry on the same connection.
import { createRequire } from 'node:module'
import { Readable, Writable } from 'node:stream'
import { pathToFileURL } from 'node:url'

import { activity, watchActivity } from './harness_activity.mjs'
import { commands, skills, commandInput, runCommand, watchCommands, modelInfo } from './harness_commands.mjs'
import { branch } from './harness_branch.mjs'
import { catalog } from './harness_catalog.mjs'
import { runShell } from './harness_tools.mjs'
import { manage } from './harness_management.mjs'
import { mount } from './harness_services.mjs'
import { registerAutomation } from './harness_automation.mjs'
import { registerRecommendations, watchPresets } from './harness_extensions.mjs'
import { registerMarketTool } from './harness_market.mjs'
import { registerDeliverables } from './harness_media.mjs'
import { registerSteering } from './harness_steer.mjs'
import { registerQuestions } from './harness_questions.mjs'

export const name = 'capri-acp'
export const inject = ['loader', 'profileContext', 'agents', 'llm', 'sessionPersistence', 'sessions']

export async function apply(ctx, settings = {}) {
  const row = [...ctx.loader.entries()].find(entry => entry.options.id === 'acp')
  const require = createRequire(ctx.profileContext.installAnchor)
  const acpPath = require.resolve('@deepseek-ai/dsh-acp')
  const acp = await import(pathToFileURL(acpPath))
  const sdk = await import(pathToFileURL(createRequire(acpPath).resolve('@agentclientprotocol/sdk')))
  const config = { ...row.options.config }
  for (const [key, value] of Object.entries(config)) {
    if (typeof value?.__jsExpr === 'string') config[key] = row.evaluate(value.__jsExpr)
  }
  const io = sdk.ndJsonStream(Writable.toWeb(process.stdout), Readable.toWeb(process.stdin))
  const output = io.writable.getWriter()
  const send = frame => output.write({ jsonrpc: '2.0', ...frame })
  const handleQuestion = registerQuestions(ctx, send)
  const steer = registerSteering(ctx, send)
  const active = watchCommands(ctx)
  // Registration adds a choice to the current-session catalog. DSH only
  // runs its reviewer after the user selects Auto. Register before resume
  // so the native permission log can restore an existing Auto selection.
  const reviewer = '@deepseek-ai/dsh-experimental-auto-review'
  if (![...ctx.loader.entries()].some(entry => entry.options.name === reviewer) &&
      ['permissionPresets', 'approval', 'llm', 'sessions', 'tools', 'workingDirectory'].every(key => ctx.get(key))) {
    try { await mount(ctx, 'dsh-experimental-auto-review') } catch (err) {
      if (err.code !== 'MODULE_NOT_FOUND') ctx.logger.warn('DSH Auto review: ' + err.message)
    }
  }
  watchPresets(ctx)
  const activate = settings.preview ? null : registerAutomation(ctx, config, send)
  const attaching = new Map()
  const describeApproval = watchApprovals(ctx)
  const describeThought = watchThoughts(ctx)
  watchActivity(ctx, send)
  ctx.on('session/event', (session, event) => {
    if (event.type !== 'assistant/message' || !event.data.usage || session.header.origin === 'subagent') return
    void send({ method: '_capri/usage', params: { sessionId: session.id, usage: event.data.usage } }).catch(() => {})
  })
  const readable = io.readable.pipeThrough(new TransformStream({
    transform(frame, controller) {
      if (handleQuestion(frame)) return
      const { method, params, id } = frame
      if (activate && (method === 'session/new' || method === 'session/resume')) attaching.set(id, params.sessionId)
      if (method === 'session/cancel' || method === 'session/close') active.get(params.sessionId)?.controller.abort()
      const input = method === 'session/prompt' && commandInput(ctx, params)
      if (!input && !method?.startsWith('_capri/')) return controller.enqueue(frame)
      // The reader must stay available for questions, approvals and cancellation.
      void dispatch(ctx, method, params, input, active, send, steer, activate).then(
        result => send({ id, result }),
        error => send({ id, error: { code: -32603, message: String(error.message || error) } }),
      ).catch(error => ctx.logger.warn('Could not reply to host: ' + error.message))
    },
  }))
  const writable = new WritableStream({ async write(frame) {
    await send(describeThought(describeApproval(frame)))
    if (!attaching.has(frame.id)) return
    const id = attaching.get(frame.id) ?? frame.result?.sessionId
    attaching.delete(frame.id)
    if (!frame.error && id) {
      void activate(id).catch(error => ctx.logger.warn('DSH schedule: ' + error.message))
      const agent = ctx.agents.get(id)
      if (agent) {
        void registerDeliverables(ctx, agent).catch(error => ctx.logger.warn('DSH deliverables: ' + error.message))
        void registerMarketTool(ctx, agent).catch(error => ctx.logger.warn('DSH market: ' + error.message))
        void registerRecommendations(ctx).catch(error => ctx.logger.warn('DSH recommendations: ' + error.message))
      }
    }
  } })
  acp.apply(ctx, { ...config, stream: { readable, writable } })
}

// DSH queues one ACP update per nonempty reasoning block, in content order.
// Match it to the committed message before the ACP projection drops timing.
function watchThoughts(ctx) {
  const pending = new Map()
  const key = (session, message) => JSON.stringify([session, message])
  ctx.on('session/event', (session, event) => {
    if (event.type !== 'assistant/message' || session.header.origin === 'subagent') return
    const { message, stream } = event.data
    if (!message?.id || !Array.isArray(message.content)) return
    const records = Array.isArray(stream) ? stream : []
    const thoughts = []
    for (const [index, block] of message.content.entries()) {
      if (block.type !== 'reasoning' || !block.text) continue
      const boundaries = records.filter(({ type, chunk }) => type === 'chunk' && chunk?.index === index &&
        (chunk.type === 'block-start' || chunk.type === 'block-end'))
      const [start, end] = boundaries
      const span = { index }
      if (boundaries.length === 2 && start.chunk.type === 'block-start' && start.chunk.blockType === 'reasoning' &&
          end.chunk.type === 'block-end' && end.chunk.block?.type === 'reasoning' && end.chunk.block.text === block.text) {
        span.startMs = start.time
        span.endMs = end.time
      }
      thoughts.push({ text: block.text, span })
    }
    if (!thoughts.length) return
    // Bound unmatched messages if the native ACP output queue fails.
    if (pending.size >= 64) pending.delete(pending.keys().next().value)
    pending.set(key(session.id, message.id), thoughts)
  })
  return frame => {
    const update = frame.params?.update
    if (update?.sessionUpdate !== 'agent_thought_chunk') return frame
    const id = key(frame.params.sessionId, update.messageId)
    const thoughts = pending.get(id)
    if (!thoughts) return frame
    const next = thoughts.shift()
    if (!thoughts.length) pending.delete(id)
    if (next.text !== update.content?.text) return frame
    return { ...frame, params: { ...frame.params, capriThought: next.span } }
  }
}

// ACP requests carry only a call id. Include the native reason and operation
// that the user is being asked to authorize, scoped to this exact request.
function watchApprovals(ctx) {
  const requests = new Map()
  const key = (session, call) => JSON.stringify([session, call])
  ctx.on('approval/request', async (request, next) => {
    if (!request.callId || !request.agent) return next()
    const id = key(request.agent.session.id, request.callId)
    requests.set(id, request)
    try { return await next() } finally { requests.delete(id) }
  })
  const tools = new Map()
  return frame => {
    const { sessionId, update, toolCall } = frame.params ?? {}
    if (update?.sessionUpdate === 'tool_call') {
      const input = update.rawInput
      const detail = input?.command ?? input?.file_path ?? input?.path
      if (typeof detail === 'string') tools.set(key(sessionId, update.toolCallId), detail)
    }
    if (update?.sessionUpdate === 'tool_call_update' && ['completed', 'failed'].includes(update.status)) {
      tools.delete(key(sessionId, update.toolCallId))
    }
    if (frame.method === 'session/request_permission') {
      const id = key(sessionId, toolCall.toolCallId)
      const request = requests.get(id)
      const reason = request?.displayReason?.zh ?? request?.reason ?? request?.displayReason?.en
      const title = [request?.toolName, tools.get(id), reason].filter(Boolean).join(' · ')
      if (title) return { ...frame, params: { ...frame.params, toolCall: { ...toolCall, title } } }
    }
    return frame
  }
}

async function dispatch(ctx, method, params, input, active, send, steer, activate) {
  if (method === '_capri/startScheduler' && activate) {
    await activate()
    return { ready: true }
  }
  if (method === '_capri/search') {
    const archived = new Set(ctx.get('workspaceRegistry').archivedSessionIds)
    const signal = AbortSignal.timeout(18000)
    const items = []
    const seen = new Set()
    let cursor
    do {
      const page = await ctx.get('sessionQuery').searchSessions({ query: params.query, limit: params.limit, cursor }, { signal })
      for (const { header, bestMatch } of page.items) {
        if (header.origin === 'subagent' || header.origin === 'side' || archived.has(header.id)) continue
        items.push({ id: header.id, cwd: header.cwd, snippet: bestMatch.snippet, updated: bestMatch.time })
        if (items.length >= params.limit) break
      }
      cursor = page.nextCursor
      if (seen.has(cursor)) throw new Error('会话检索游标重复')
      seen.add(cursor)
    } while (cursor && items.length < params.limit)
    return { items }
  }
  if (method === '_capri/archive' || method === '_capri/unarchive') {
    const { sessionId } = params
    const live = ctx.agents.get(sessionId)
    if (live && (live.status !== 'idle' || active.has(sessionId))) throw new Error('请先停止当前回合')
    const registry = ctx.get('workspaceRegistry')
    if (method === '_capri/archive') await registry.archiveSession(sessionId)
    else await registry.unarchiveSession(sessionId)
    return { sessionId, archived: registry.archivedSessionIds.includes(sessionId) }
  }
  const agent = ctx.agents.get(params.sessionId)
  if (!agent || agent.session.header.origin === 'subagent') throw new Error('会话不可用')
  if (method === '_capri/steer' || method === '_capri/clearQueue') return steer(agent, method, params)
  if (method === '_capri/branch') return branch(ctx, agent, params)
  if (method === '_capri/shell') return runShell(ctx, agent, params.command, active, send)
  if (method === '_capri/manage') return manage(ctx, agent, params)
  if (method.startsWith('_capri/catalog/')) return catalog(ctx, agent, method, params)
  if (method.startsWith('_capri/activity/')) return activity(ctx, agent, method, params)
  if (input || method === '_capri/compact') {
    return runCommand(ctx, agent, input || { line: '/compact', attachments: [] }, active, send)
  }
  switch (method) {
    case '_capri/modes': {
      const permissions = ctx.get('permissionPresets')
      const plan = ctx.get('planMode')
      if (params.plan !== undefined && !plan) throw new Error('当前会话未开启计划服务')
      if (params.permission) {
        if (!permissions.catalog().options.some(option => option.value === params.permission)) throw new Error('未知的权限预设')
        const command = await ctx.get('commands').execute(agent, '/permission ' + params.permission, [], new AbortController().signal)
        if (!command || command.result.kind === 'error') throw new Error(command?.result.text ?? '切换权限失败')
      }
      if (typeof params.plan === 'boolean') plan.set(agent, params.plan)
      if (params.permission || params.plan !== undefined) await ctx.sessions.flush(agent.session)
      const state = plan?.get(agent)
      return {
        permission: permissions.current(agent.session),
        options: permissions.catalog().options.map(option => {
          const spec = permissions.resolve(option.value)
          if (option.value === 'auto') return { ...option, name: '自动审查',
            description: '不限制文件访问。模型逐次审查工具调用，拒绝时请求人工审批。' }
          const access = { 'read-only': '只读工作区', 'workspace-write': '允许写入工作区', 'danger-full-access': '不限制文件访问' }
          const approval = spec.approval === 'ask' ? '敏感操作按需审批' : '无需审批'
          return {
            ...option, description: [access[spec.sandbox] ?? spec.sandbox, approval].join('，'),
            unrestricted: spec.sandbox === 'danger-full-access' && spec.approval === 'never',
          }
        }),
        plan: state?.pending ?? state?.active,
      }
    }
    case '_capri/modelInfo': return modelInfo(ctx, agent)
    case '_capri/commands': return commands(ctx, agent)
    case '_capri/skills': return { items: await skills(ctx, agent) }
    case '_capri/team': {
      const team = ctx.get('agentTeams')
      const change = params.change
      switch (change?.action) {
        case undefined: break
        case 'enable': case 'disable': await team.setEnabled(agent, change.action === 'enable'); break
        case 'create':
          await team.createTask(agent, {
            subject: change.subject, description: change.description || change.subject,
            writeScopes: change.writeScopes, blockedBy: change.blockedBy,
          })
          break
        case 'claim': case 'release': case 'complete': case 'reopen': case 'edit': case 'set_dependencies':
          await team.updateTask(agent, {
            taskId: change.taskId, expectedRevision: change.expectedRevision, action: change.action,
            subject: change.subject, description: change.description || change.subject,
            writeScopes: change.writeScopes, blockedBy: change.blockedBy,
          })
          break
        default: throw new Error('不支持的团队任务操作')
      }
      const enabled = team.isEnabled(agent)
      return { enabled, tasks: enabled ? team.listTasks(agent) : [] }
    }
    default: throw new Error('不支持的会话操作')
  }
}
