import { randomUUID } from 'node:crypto'
import { withToolImages } from './harness_media.mjs'

// Keep manual operations on the same scoped registry, sandbox, approvals and
// job manager as the native agent. No model turn or synthetic model tool log.
export function runTool(ctx, agent, name, args, signal, id = randomUUID()) {
  const tools = ctx.get('agentPresets')?.serviceFor(agent, 'tools') ?? ctx.get('tools')
  if (!tools?.get(name, agent)) throw new Error('当前会话未加载工具 ' + name)
  return agent.runMaintenance(async maintenance => {
    const operation = AbortSignal.any([signal, maintenance])
    const batch = await ctx.agents.withInitiator(agent, () => tools.execute({
      agent, signal: operation,
      calls: [{ type: 'tool-call', id, name, arguments: JSON.stringify(args) }],
    }))
    operation.throwIfAborted()
    const row = batch.results.find(item => item.callId === id)
    if (!row) throw new Error('未收到工具结果')
    return withToolImages(ctx, row.result, operation)
  })
}

export async function runShell(ctx, agent, command, active, send) {
  if (typeof command !== 'string' || !command.trim()) throw new Error('缺少命令')
  if (active.has(agent.id) || agent.status !== 'idle') throw new Error('请先停止当前回合')
  const tools = ctx.get('agentPresets')?.serviceFor(agent, 'tools') ?? ctx.get('tools')
  const shellTool = tools?.get('bash', agent) ? 'bash' : tools?.get('pwsh', agent) ? 'pwsh' : 'bash'
  const controller = new AbortController()
  const id = 'capri-shell-' + randomUUID()
  const args = { description: '执行用户输入的命令', command }
  const emit = update => send({ method: 'session/update', params: { sessionId: agent.id,
    update: { toolCallId: id, title: shellTool, kind: 'execute', ...update } } })
  // DSH maintenance tools don't create a model turn. Use the native log-only
  // command lifecycle so reopening the session can recover the user's shell.
  agent.session.append('command/run', { commandId: id, name: shellTool, args: command, source: { kind: 'user' } })
  active.set(agent.id, { agent, controller })
  let outcome
  try {
    await emit({ sessionUpdate: 'tool_call', rawInput: args, status: 'in_progress' })
    const result = await runTool(ctx, agent, shellTool, args, controller.signal, id)
    const value = result.value
    const content = result.content.map(content => ({ type: 'content', content }))
    outcome = { kind: result.isError ? 'error' : 'success',
      text: result.content.filter(block => block.type === 'text').map(block => block.text).join('\n') }
    await emit({ sessionUpdate: 'tool_call_update', content, status: result.isError ? 'failed' : 'completed',
      rawOutput: value && { exitCode: value.exitCode, stdout: value.stdout?.text, stderr: value.stderr?.text,
        output: value.output, timedOut: value.timedOut, jobId: value.jobId } })
    return { stopReason: 'end_turn' }
  } catch (error) {
    outcome = { kind: 'error', text: controller.signal.aborted ? '命令已取消' : String(error.message || error) }
    await emit({ sessionUpdate: 'tool_call_update', status: 'failed', rawOutput: { cancelled: controller.signal.aborted } })
    if (controller.signal.aborted) return { stopReason: 'cancelled' }
    throw error
  } finally {
    try {
      agent.session.append('command/done', { commandId: id, ...outcome })
      await ctx.sessions.flush(agent.session)
    } finally {
      active.delete(agent.id)
    }
  }
}
