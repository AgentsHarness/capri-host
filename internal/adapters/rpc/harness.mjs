// DSH owns the ACP transport and session lifecycle. Use its stream option
// to expose native services that ACP v1 doesn't carry on the same connection.
import { createRequire } from 'node:module'
import { Readable, Writable } from 'node:stream'
import { pathToFileURL } from 'node:url'

import { activity, watchActivity } from './harness_activity.mjs'
import { commands, skills, commandInput, runCommand, watchCommands, modelInfo } from './harness_commands.mjs'
import { archive } from './harness_archive.mjs'
import { branch } from './harness_branch.mjs'
import { catalog } from './harness_catalog.mjs'
import { registerSteering } from './harness_steer.mjs'
import { registerQuestions } from './harness_questions.mjs'

export const name = 'capri-acp'
export const inject = ['loader', 'profileContext', 'agents', 'llm', 'sessionPersistence', 'sessions']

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
  const io = sdk.ndJsonStream(Writable.toWeb(process.stdout), Readable.toWeb(process.stdin))
  const output = io.writable.getWriter()
  const send = frame => output.write({ jsonrpc: '2.0', ...frame })
  const handleQuestion = registerQuestions(ctx, send)
  const steer = registerSteering(ctx, send)
  const active = watchCommands(ctx)
  const describeApproval = watchApprovals(ctx)
  watchActivity(ctx, send)
  ctx.on('session/event', (session, event) => {
    if (event.type !== 'assistant/message' || !event.data.usage || session.header.origin === 'subagent') return
    void send({ method: '_capri/usage', params: { sessionId: session.id, usage: event.data.usage } }).catch(() => {})
  })
  const readable = io.readable.pipeThrough(new TransformStream({
    transform(frame, controller) {
      if (handleQuestion(frame)) return
      const { method, params, id } = frame
      if (method === 'session/cancel' || method === 'session/close') active.get(params.sessionId)?.controller.abort()
      const input = method === 'session/prompt' && commandInput(ctx, params)
      if (!input && !method?.startsWith('_capri/')) return controller.enqueue(frame)
      // The reader must stay available for questions, approvals and cancellation.
      void dispatch(ctx, method, params, input, active, send, steer).then(
        result => send({ id, result }),
        error => send({ id, error: { code: -32603, message: String(error.message || error) } }),
      ).catch(error => ctx.logger.warn('Could not reply to host: ' + error.message))
    },
  }))
  const writable = new WritableStream({ write: frame => send(describeApproval(frame)) })
  acp.apply(ctx, { ...config, stream: { readable, writable } })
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

async function dispatch(ctx, method, params, input, active, send, steer) {
  if (method.startsWith('_capri/archive/')) return archive(ctx, method, params)
  const agent = ctx.agents.get(params.sessionId)
  if (!agent || agent.session.header.origin === 'subagent') throw new Error('会话不可用')
  if (method === '_capri/steer' || method === '_capri/clearQueue') return steer(agent, method, params)
  if (method === '_capri/branch') return branch(ctx, agent, params)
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
