// The model reads skill gestures natively. Use the registered command
// handlers for controls so their arguments never become ordinary prompts.
const supported = new Set([
  '@deepseek-ai/dsh-command-compact', '@deepseek-ai/dsh-command-goal',
  '@deepseek-ai/dsh-permission-presets', '@deepseek-ai/dsh-plan-mode',
])

function descriptors(ctx, agent) {
  return (ctx.get('commands')?.list(agent) ?? []).filter(item => supported.has(item.definitionId))
}

// ACP advertises image transport once, based on the profile default. The
// active provider/model route can change independently after initialization.
export async function modelInfo(ctx, agent, signal) {
  const route = agent.model.current()
  if (!route?.provider || !route.model) throw new Error('会话未选择模型')
  const { provider, model } = route
  const info = await ctx.llm.resolveModelInfo(provider, model, signal)
  const current = agent.model.current()
  if (ctx.agents.get(agent.id) !== agent || current?.provider !== provider || current.model !== model) {
    throw new Error('读取模型能力期间会话或模型已切换')
  }
  return {
    sessionId: agent.id,
    modelId: JSON.stringify([provider, model]),
    supportsImages: info.inputModalities?.includes('image') === true,
    contextWindow: info.context?.contextWindow,
  }
}

export async function skills(ctx, agent) {
  const dir = ctx.get('workingDirectory')
  const host = dir?.host(agent.session)
  const options = { scope: agent, cwd: host?.cwd ?? dir?.get(agent.session), host: host?.id }
  const list = await ctx.get('skills')?.list(options) ?? []
  return list.map(item => ({
    name: item.name, description: item.description, scope: item.provider,
    enabled: true, userInvocable: item.invocation.userInvocable,
  }))
}

export async function commands(ctx, agent) {
  const items = descriptors(ctx, agent).map(item => ({
    name: item.name, description: item.description, argHint: item.input?.hint, source: 'runtime',
  }))
  for (const skill of await skills(ctx, agent)) {
    if (skill.userInvocable && /^[a-z0-9]+(?:-[a-z0-9]+)*$/.test(skill.name)) {
      items.push({ name: skill.name, source: 'skill', description: skill.description, scope: skill.scope })
    }
  }
  return { items }
}

export function commandInput(ctx, params) {
  const text = params.prompt.find(block => block.type === 'text')
  const name = text?.text.match(/^\/([^\s]+)/)?.[1]
  if (!name) return
  const agent = ctx.agents.get(params.sessionId)
  const command = agent && descriptors(ctx, agent).find(item => item.name === name)
  if (!command) return
  const line = name === 'goal' && /^\/goal\s+status\s*$/.test(text.text) ? '/goal' : text.text
  return { line, attachments: params.prompt.filter(block => block !== text), command }
}

// Custom commands run outside the ACP prompt slot. Correlate their own
// errors to the live agent, including errors emitted before turn/start.
export function watchCommands(ctx) {
  const active = new Map()
  ctx.on('agent/error', ({ agent, error }) => {
    const run = active.get(agent.id)
    if (run?.agent === agent) run.error = error
  })
  ctx.on('session/event', (session, event) => {
    const run = active.get(session.id)
    if (run?.agent.session !== session || event.type !== 'turn/end') return
    const reason = event.data.reason
    run.error = reason.kind === 'error' ? new Error(reason.error.message) : undefined
  })
  ctx.on('agent/disposed', ({ agent }) => {
    const run = active.get(agent.id)
    if (run?.agent === agent) run.controller.abort()
  })
  return active
}

export async function runCommand(ctx, agent, input, active, send) {
  const sessionId = agent.session.id
  if (active.has(sessionId) || agent.status !== 'idle') throw new Error('请先停止当前回合')
  const controller = new AbortController()
  const { signal } = controller
  const run = { agent, controller }
  active.set(sessionId, run)
  const cancelled = Promise.withResolvers()
  const goals = ctx.get('goals')
  const goal = input.command?.definitionId === '@deepseek-ai/dsh-command-goal'
  const pause = () => {
    const state = goal && goals?.get(agent)
    if (state?.phase === 'active' && state.activation === 'armed') goals.pause(agent, { id: state.id, revision: state.revision })
  }
  const onCancel = () => {
    cancelled.resolve()
    try { pause() } catch (error) { ctx.logger.warn('Could not pause goal: ' + error.message) }
  }
  signal.addEventListener('abort', onCancel, { once: true })
  try {
    const images = input.attachments.map(block => {
      if (block.type !== 'image') throw new Error('命令仅接受一段文本和可选图片')
      return { type: 'image', data: block.data, mediaType: block.mimeType }
    })
    // The native slash handler bypasses ACP prompt admission. Check before
    // execute() can persist an image, create a goal or switch plan mode.
    if (images.length && !(await modelInfo(ctx, agent, signal)).supportsImages) {
      throw new Error('当前模型不支持图片输入')
    }
    const execution = await ctx.get('commands').execute(agent, input.line, images, signal)
    if (!execution) throw new Error('当前会话未提供这条命令')
    const { result } = execution
    if (result.kind === 'error') throw new Error(result.text)
    if (input.command && result.text) {
      const update = { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: result.text + '\n' } }
      await send({ method: 'session/update', params: { sessionId, update } })
    }
    // /plan with a message and /goal can admit work after the command
    // handler returns. Keep the host turn alive until the tree settles.
    while (!signal.aborted) {
      await Promise.race([agent.whenIdle(), cancelled.promise])
      if (signal.aborted || run.error) break
      const seq = agent.session.seq
      const children = await Promise.race([ctx.get('subagents')?.waitForTreeWork(agent), cancelled.promise])
      if (signal.aborted || run.error) break
      if (children || agent.status !== 'idle' || seq !== agent.session.seq) continue
      const state = goal && goals?.get(agent)
      if (signal.aborted || state?.phase !== 'active' || state.activation !== 'armed') break
      await new Promise(resolve => setTimeout(resolve, 100))
    }
    // ACP forwards cancellation to the parent agent. It may have detached
    // children whose lifetime is independent of this command.
    if (signal.aborted) await agent.whenIdle()
    if (run.error && !signal.aborted) throw run.error
    await ctx.sessions.flush(agent.session)
    return { stopReason: signal.aborted ? 'cancelled' : 'end_turn', text: result.text }
  } catch (error) {
    if (signal.aborted) return { stopReason: 'cancelled' }
    if (run.error) pause()
    throw error
  } finally {
    signal.removeEventListener('abort', onCancel)
    active.delete(sessionId)
  }
}
