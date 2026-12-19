function committedSpan(records, index, text) {
  const boundaries = records.filter(({ type, chunk }) => type === 'chunk' && chunk?.index === index &&
    (chunk.type === 'block-start' || chunk.type === 'block-end'))
  const [start, end] = boundaries
  if (boundaries.length === 2 && start.chunk.type === 'block-start' && start.chunk.blockType === 'reasoning' &&
      end.chunk.type === 'block-end' && end.chunk.block?.type === 'reasoning' && end.chunk.block.text === text) {
    return { index, startMs: start.time, endMs: end.time }
  }
  return { index }
}

function toolPreview(block, chunk, time, PartialArguments) {
  if (!PartialArguments) return
  block.args ??= new PartialArguments()
  block.args.append(chunk.argumentsDelta)
  if (chunk.name) block.name = chunk.name
  if (!block.name || !chunk.id || (block.lastPreview != null && time - block.lastPreview < 80)) return
  const keys = block.args.keys()
  if (!keys.length) return
  block.lastPreview = time
  const rawInput = Object.fromEntries(keys.map(key => [key, block.args.textPrefix(key, 8192) ?? block.args.value(key)]))
  return { sessionUpdate: 'tool_call_update', toolCallId: chunk.id, title: block.name,
    status: 'in_progress', transient: true, rawInput }
}

const updates = { reasoning: 'agent_thought_chunk', text: 'agent_message_chunk' }

export function watchAssistant(ctx, send, PartialArguments) {
  const attempts = new WeakMap()
  const pending = new Map()
  const key = (session, message) => JSON.stringify([session, message])
  ctx.on('agent/assistant-stream', ({ agent, frame }) => {
    if (agent.session.header.origin === 'subagent' || ctx.agents.get(agent.id) !== agent) return
    const session = agent.session
    if (frame.type === 'start') {
      attempts.set(session, { ...frame, blocks: new Map() })
      return
    }
    const attempt = attempts.get(session)
    if (!attempt || attempt.attemptId !== frame.attemptId) return
    if (frame.type === 'end') {
      if (frame.outcome?.eventType !== 'assistant/message') attempts.delete(session)
      return
    }
    if (frame.type !== 'chunk') return
    const { chunk, time } = frame
    const index = chunk.index
    if (!Number.isInteger(index)) return
    const block = attempt.blocks.get(index) ?? { index, text: '' }
    if (block.closed) return
    attempt.blocks.set(index, block)
    const emit = (update, capriThought) => {
      const params = { sessionId: session.id, update, capriThought }
      void Promise.resolve(send({ method: 'session/update', params })).catch(() => {})
    }
    if (chunk.type === 'block-start') {
      if (chunk.blockType === 'reasoning') block.startMs = time
      return
    }
    if (chunk.type === 'tool-call-delta') {
      const preview = toolPreview(block, chunk, time, PartialArguments)
      if (preview) emit(preview)
      return
    }
    let text
    if (chunk.type === 'block-end') {
      block.closed = true
      block.type = chunk.block.type
      if (!updates[block.type] || !chunk.block.text?.startsWith(block.text)) return
      text = chunk.block.text.slice(block.text.length)
    } else if (chunk.type === 'text-delta' || chunk.type === 'reasoning-delta') {
      block.type = chunk.type === 'text-delta' ? 'text' : 'reasoning'
      text = chunk.text
    } else return
    const thought = block.type === 'reasoning'
    const endMs = thought && block.closed && time > block.startMs ? time : undefined
    if (!text && !(endMs && block.text)) return
    block.text += text
    emit({ sessionUpdate: updates[block.type], messageId: attempt.attemptId, content: { type: 'text', text } },
      thought ? { index, startMs: block.startMs, endMs } : undefined)
  })
  ctx.on('session/event', (session, event) => {
    if (event.type !== 'assistant/message' || session.header.origin === 'subagent') return
    const { message, stream, turn, step } = event.data
    if (!message?.id || !Array.isArray(message.content)) return
    const attempt = attempts.get(session)
    const live = attempt && attempt.turn === turn && attempt.step === step
    const blocks = live ? [...attempt.blocks.values()] : []
    if (live) attempts.delete(session)
    const queue = []
    for (const [index, block] of message.content.entries()) {
      if (!updates[block.type] || !block.text) continue
      const sent = blocks[index]
      const streamed = sent?.type === block.type && sent.text
      const span = block.type === 'reasoning' && !streamed
        ? committedSpan(Array.isArray(stream) ? stream : [], index, block.text) : undefined
      queue.push({ sessionUpdate: updates[block.type], text: block.text, span,
        prefix: streamed || '', messageId: streamed ? attempt.attemptId : message.id, index: sent?.index })
    }
    if (!queue.length) return
    if (pending.size >= 64) pending.delete(pending.keys().next().value)
    pending.set(key(session.id, message.id), queue)
  })
  return frame => {
    const update = frame.params?.update
    if (update?.content?.type !== 'text' || !update.messageId) return frame
    const id = key(frame.params.sessionId, update.messageId)
    const queue = pending.get(id)
    const next = queue?.[0]
    if (!next || next.sessionUpdate !== update.sessionUpdate || next.text !== update.content.text) return frame
    queue.shift()
    if (!queue.length) pending.delete(id)
    if (!next.prefix) return next.span ? { ...frame, params: { ...frame.params, capriThought: next.span } } : frame
    if (!next.text.startsWith(next.prefix) || next.text === next.prefix) return
    const text = next.text.slice(next.prefix.length)
    return { ...frame, params: { ...frame.params, capriThought: { index: next.index },
      update: { ...update, messageId: next.messageId, content: { type: 'text', text } } } }
  }
}
