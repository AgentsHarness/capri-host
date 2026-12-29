// DSH owns the ACP transport and session lifecycle. Use its stream option
// to expose native services that ACP v1 doesn't carry on the same connection.
import { createRequire } from 'node:module'
import { Readable, Writable } from 'node:stream'
import { pathToFileURL } from 'node:url'

import { activity, watchActivity } from './harness_activity.mjs'
import { watchAssistant } from './harness_stream.mjs'
import { commands, skills, commandInput, runCommand, watchCommands, modelInfo } from './harness_commands.mjs'
import { branch, cloneArchive } from './harness_branch.mjs'
import { catalog } from './harness_catalog.mjs'
import { runShell } from './harness_tools.mjs'
import { manage } from './harness_management.mjs'
import { mount, scoped } from './harness_services.mjs'
import { acpPresetContext, agentPresetOptions, loadWebPresets } from './harness_presets.mjs'
import { registerAutomation } from './harness_automation.mjs'
import { registerRecommendations, watchPresets } from './harness_extensions.mjs'
import { registerMarketTool } from './harness_market.mjs'
import { registerDeliverables } from './harness_media.mjs'
import { registerSteering } from './harness_steer.mjs'
import { registerQuestions } from './harness_questions.mjs'

export const name = 'capri-acp'
export const inject = ['loader', 'profileContext', 'agents', 'llm', 'sessionPersistence', 'sessions']

async function acpModelRoutes(ctx, config) {
  const catalogs = await Promise.all(ctx.llm.listProviders().map(provider =>
    ctx.llm.listModels(provider.id).catch(() => [])))
  const models = catalogs.flat()
  const lookup = route => route && models.find(model => model.provider === route.provider && model.id === route.model)
  const current = lookup(config)
  const saved = lookup(ctx.get('agentDefaultModel')?.currentSelection())
  const legacyDefault = config.provider === 'deepseek-official' && config.model === 'deepseek-v4-flash'
  const session = legacyDefault && !current && saved
    ? { provider: saved.provider, model: saved.id }
    : { provider: config.provider, model: config.model }
  const vision = [current, saved, ...models].find(model => model?.inputModalities?.includes('image'))
  const handshake = vision ? { provider: vision.provider, model: vision.id } : session
  return { session, handshake }
}

export async function apply(ctx) {
  const row = [...ctx.loader.entries()].find(entry => entry.options.id === 'acp')
  const require = createRequire(ctx.profileContext.installAnchor)
  const acpPath = require.resolve('@deepseek-ai/dsh-acp')
  const acp = await import(pathToFileURL(acpPath))
  const sdk = await import(pathToFileURL(createRequire(acpPath).resolve('@agentclientprotocol/sdk')))
  const config = { ...row.options.config }
  for (const [key, value] of Object.entries(config)) {
    if (typeof value?.__jsExpr === 'string') config[key] = row.evaluate(value.__jsExpr)
  }
  const routes = await acpModelRoutes(ctx, config)
  const bridge = { ...config, ...routes.handshake }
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
  const workspaceChanges = '@deepseek-ai/dsh-workspace-changes'
  if (![...ctx.loader.entries()].some(entry => entry.options.name === workspaceChanges) &&
      ['subprocess', 'fs'].every(key => ctx.get(key))) {
    try {
      await mount(ctx, 'dsh-workspace-changes', {
        timeoutMs: 3000, outputMaxBytes: 8388608, maxFiles: 500, maxFileBytes: 2097152, diffTimeoutMs: 100,
      })
    } catch (err) {
      if (err.code !== 'MODULE_NOT_FOUND') ctx.logger.warn('DSH workspace changes: ' + err.message)
    }
  }
  await loadWebPresets(ctx)
  watchPresets(ctx)
  let creating
  const activate = registerAutomation(ctx, routes.session, send)
  const attaching = new Map()
  const describeApproval = watchApprovals(ctx)
  let PartialArguments
  try {
    const values = await import(pathToFileURL(require.resolve('@deepseek-ai/dsh-util-values')))
    PartialArguments = values.PartialArguments
  } catch (err) {
    if (err.code !== 'MODULE_NOT_FOUND') throw err
  }
  const projectAssistant = watchAssistant(ctx, send, PartialArguments)
  watchActivity(ctx, send)
  ctx.on('session/event', (session, event) => {
    if (event.type !== 'assistant/message' || !event.data.usage || session.header.origin === 'subagent') return
    void send({ method: '_capri/usage', params: { sessionId: session.id, usage: event.data.usage } }).catch(() => {})
  })
  const readable = io.readable.pipeThrough(new TransformStream({
    transform(frame, controller) {
      if (handleQuestion(frame)) return
      const { method, params, id } = frame
      if (method === 'session/new') {
        if (creating) return send({ id, error: { code: -32603, message: 'DSH 正在创建会话' } })
        creating = { id, agentPreset: params._meta?.agentPreset }
      }
      if (method === 'session/new' || method === 'session/resume') {
        Object.assign(bridge, routes.session)
        attaching.set(id, params.sessionId)
      }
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
    if (creating && frame.id === creating.id && !frame.method) {
      creating = undefined
      if (frame.result?.sessionId) {
        const agent = ctx.agents.get(frame.result.sessionId)
        const agentPreset = agent && ctx.get('agentPresets').composedPreset(agent.ctx)
        frame.result._meta = { ...frame.result._meta, agentPreset }
      }
    } else if (!frame.method && !frame.error && attaching.has(frame.id)) {
      const id = attaching.get(frame.id) ?? frame.result?.sessionId
      const agent = id && ctx.agents.get(id)
      const agentPreset = agent && ctx.get('agentPresets').composedPreset(agent.ctx)
      if (agentPreset && frame.result) {
        frame.result._meta = { ...frame.result._meta, agentPreset }
      }
    }
    const projected = projectAssistant(describeApproval(frame))
    if (projected) await send(projected)
    if (!attaching.has(frame.id)) return
    const id = attaching.get(frame.id) ?? frame.result?.sessionId
    attaching.delete(frame.id)
    if (!frame.error && id) {
      void activate().catch(error => ctx.logger.warn('DSH schedule: ' + error.message))
      const agent = ctx.agents.get(id)
      if (agent) {
        void registerDeliverables(ctx, agent).catch(error => ctx.logger.warn('DSH deliverables: ' + error.message))
        void registerMarketTool(ctx, agent).catch(error => ctx.logger.warn('DSH market: ' + error.message))
        void registerRecommendations(ctx).catch(error => ctx.logger.warn('DSH recommendations: ' + error.message))
      }
    }
  } })
  bridge.stream = { readable, writable }
  acp.apply(acpPresetContext(ctx, () => creating?.agentPreset), bridge)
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
  if (method === '_capri/startScheduler') {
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
  if (method === '_capri/checkDelete' || method === '_capri/finishDelete') {
    const { sessionId } = params
    const registry = ctx.get('workspaceRegistry')
    if (!registry.archivedSessionIds.includes(sessionId)) throw new Error('会话已移出归档，请刷新列表')
    const activity = await ctx.waterfall('workspace/session-activity', { sessionId }, () => Promise.resolve([]))
    if (activity.length || active.has(sessionId) || ctx.agents.get(sessionId)) throw new Error('会话仍在使用中')
    const stored = await ctx.sessionPersistence.stat(sessionId)
    if (method === '_capri/checkDelete') {
      if (stored?.header.id !== sessionId || stored.location?.kind !== 'jsonl') throw new Error('仅支持删除独立文件存储的会话')
      return { sessionId, path: stored.location.path }
    }
    if (stored) throw new Error('原生会话仍存在，请刷新列表')
    // Native search reconciles deleted logs when it observes the next query.
    await ctx.get('sessionQuery')?.searchSessions({ query: sessionId, limit: 1 }, { signal: AbortSignal.timeout(12000) })
    await registry.unarchiveSession(sessionId)
    return { sessionId, archived: registry.archivedSessionIds.includes(sessionId) }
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
  if (!agent && method === '_capri/branch' && params.action === 'clone') return cloneArchive(ctx, params)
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
      const plan = scoped(ctx, agent, 'planMode')
      const presets = ctx.get('agentPresets')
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
        agentPreset: presets.composedPreset(agent.ctx),
        agentPresets: await agentPresetOptions(presets),
        permission: permissions.current(agent.session),
        options: permissions.catalog().options.map(option => {
          const spec = permissions.resolve(option.value)
          if (option.value === 'auto') return { ...option, name: '帮我审批',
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
