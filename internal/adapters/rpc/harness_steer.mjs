import { createRequire } from 'node:module'
import { modelInfo } from './harness_commands.mjs'

// agent.steer can wake an idle agent. Admit a steering message only to the
// same live turn, even when an image upload races cancellation or settlement.
export function registerSteering(ctx, send) {
  const require = createRequire(ctx.profileContext.installAnchor)
  const { createUserMessage } = require('@deepseek-ai/dsh-llm')
  const turns = new WeakMap()
  const pending = new WeakMap()
  ctx.on('agent/pre-step', ({ agent, signal }, next) => {
    turns.set(agent.session, signal)
    return next()
  })
  ctx.on('session/event', (session, event) => {
    if (event.type === 'turn/end') turns.delete(session)
    if (event.type !== 'user/message') return
    const entries = pending.get(session)
    const blocks = entries?.get(event.data.id)
    if (!blocks) return
    entries.delete(event.data.id)
    void send({ method: '_capri/steered', params: { sessionId: session.id, blocks } })
      .catch(error => ctx.logger.warn('Could not report delivered steer: ' + error.message))
  })

  return async (agent, method, { prompt }) => {
    const session = agent.session
    const entries = pending.get(session) ?? new Map()
    if (method === '_capri/clearQueue') {
      // Remove only our own still-pending messages. Runtime context and
      // steering already claimed by a running step belong to the agent.
      let removed = 0
      for (const id of entries.keys()) {
        if (agent.inbox.remove(id) || !turns.has(session)) {
          entries.delete(id)
          removed++
        }
      }
      return { removed }
    }
    const signal = turns.get(session)
    if (!signal || signal.aborted || agent.status !== 'running') throw new Error('当前回合已结束')
    const images = prompt.filter(block => block.type === 'image')
    let refs = []
    if (images.length) {
      if (!(await modelInfo(ctx, agent, signal)).supportsImages) throw new Error('当前模型不支持图片输入')
      const attachments = ctx.get('attachments')
      if (!attachments) throw new Error('当前会话不支持图片附件')
      refs = await attachments.saveImages(images.map(block => {
        const data = Buffer.from(block.data, 'base64')
        if (data.toString('base64') !== block.data) throw new Error('图片数据无效')
        return { data, mediaType: block.mimeType }
      }))
    }
    if (signal.aborted || turns.get(session) !== signal || ctx.agents.get(agent.id) !== agent) {
      throw new Error('引导消息所属的回合已结束')
    }
    let index = 0
    const content = prompt.map(block => {
      if (block.type === 'text') return { type: 'text', text: block.text }
      if (block.type === 'image') return { type: 'image', attachment: refs[index++] }
      throw new Error('引导消息仅支持文本与图片')
    })
    const message = createUserMessage({ source: { kind: 'user' }, content })
    pending.set(session, entries)
    entries.set(message.id, prompt)
    try {
      agent.steer(message)
    } catch (error) {
      entries.delete(message.id)
      throw error
    }
    return { queued: true }
  }
}
