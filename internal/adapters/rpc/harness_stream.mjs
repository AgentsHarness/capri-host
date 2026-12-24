// Providers may omit block-start and defer block-end until the entire
// response is complete. Keep the boundary rule in sync with dshThought.
function startsBlock(chunk) {
  return chunk.type === 'block-start' || chunk.type === 'reasoning-delta' ||
    chunk.type === 'text-delta' || chunk.type === 'tool-call-delta'
}

function committedSpan(records, index, text) {
  let start = 0
  let end = 0
  let nextStart = 0
  for (const record of records) {
    if (record.type !== 'chunk' || !record.chunk) continue
    const { chunk, time } = record
    if (chunk.index === index) {
      if (chunk.type === 'block-start') {
        if (chunk.blockType !== 'reasoning' || start || end) return { index }
        start = time
      } else if (chunk.type === 'reasoning-delta' && !start) {
        start = time
      } else if (chunk.type === 'block-end') {
        if (!start || end || chunk.block?.type !== 'reasoning' || chunk.block.text !== text) return { index }
        end = time
      }
    } else if (start > 0 && !end && !nextStart && Number.isInteger(chunk.index) && startsBlock(chunk) && time > start) {
      nextStart = time
    }
  }
  if (start > 0 && end > start) {
    return { index, startMs: start, endMs: nextStart > start && nextStart < end ? nextStart : end }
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
  const flushRate = (session, attempt, time, force) => {
    if (!attempt.rateBuf) return
    const ts = Number.isFinite(time) && time > 0 ? time : attempt.rateLastTime
    if (!force && attempt.rateEmitAt > 0 && ts > 0 && ts - attempt.rateEmitAt < 80) return
    const text = attempt.rateBuf
    attempt.rateBuf = ''
    if (ts > 0) attempt.rateEmitAt = ts
    const params = { sessionId: session.id, text }
    if (attempt.streamStartMs > 0) params.streamStartMs = attempt.streamStartMs
    if (ts > 0) params.time = ts
    void Promise.resolve(send({ method: '_capri/streamDelta', params })).catch(() => {})
  }
  ctx.on('agent/assistant-stream', ({ agent, frame }) => {
    if (agent.session.header.origin === 'subagent' || ctx.agents.get(agent.id) !== agent) return
    const session = agent.session
    if (frame.type === 'start') {
      attempts.set(session, { ...frame, blocks: new Map(), streamStartMs: 0, rateBuf: '', rateEmitAt: 0, rateLastTime: 0 })
      return
    }
    const attempt = attempts.get(session)
    if (!attempt || attempt.attemptId !== frame.attemptId) return
    if (frame.type === 'end') {
      flushRate(session, attempt, attempt.rateLastTime, true)
      if (frame.outcome?.eventType !== 'assistant/message') attempts.delete(session)
      return
    }
    if (frame.type !== 'chunk') return
    const { chunk, time } = frame
    const index = chunk.index
    if (!Number.isInteger(index)) return
    if (!attempt.streamStartMs && Number.isFinite(time) && time > 0) attempt.streamStartMs = time
    const block = attempt.blocks.get(index) ?? { index, text: '' }
    if (block.closed) return
    attempt.blocks.set(index, block)
    const emit = (update, capriThought, ts = time) => {
      const params = { sessionId: session.id, update, capriThought }
      const meta = {}
      if (attempt.streamStartMs > 0) meta.streamStartMs = attempt.streamStartMs
      if (Number.isFinite(ts) && ts > 0) meta.agentTimestampMs = ts
      if (meta.streamStartMs || meta.agentTimestampMs) params._meta = meta
      void Promise.resolve(send({ method: 'session/update', params })).catch(() => {})
    }
    const sealReasoningBefore = (nextIndex, ts) => {
      for (const prev of attempt.blocks.values()) {
        if (prev.index === nextIndex || prev.closed || prev.sealed || prev.type !== 'reasoning' || !prev.text) continue
        const endMs = prev.startMs && ts > prev.startMs ? ts : (prev.startMs && prev.lastMs > prev.startMs ? prev.lastMs : undefined)
        if (!endMs) continue
        prev.sealed = true
        prev.endMs = endMs
        emit({ sessionUpdate: updates.reasoning, messageId: attempt.attemptId, content: { type: 'text', text: '' } },
          { index: prev.index, startMs: prev.startMs, endMs }, endMs)
      }
    }
    if (startsBlock(chunk) && attempt.lastIndex !== index) {
      sealReasoningBefore(index, time)
      attempt.lastIndex = index
    }
    if (chunk.type === 'block-start') {
      if (chunk.blockType === 'reasoning') {
        block.type = 'reasoning'
        block.startMs = time
      }
      return
    }
    if (chunk.type === 'tool-call-delta') {
      if (chunk.argumentsDelta) {
        attempt.rateBuf += chunk.argumentsDelta
        if (Number.isFinite(time) && time > 0) attempt.rateLastTime = time
        flushRate(session, attempt, time, false)
      }
      const preview = toolPreview(block, chunk, time, PartialArguments)
      if (preview) emit(preview)
      return
    }
    let text
    if (chunk.type === 'block-end') {
      if (chunk.block?.type === 'tool-call') {
        block.closed = true
        flushRate(session, attempt, time, true)
        return
      }
      block.closed = true
      block.type = chunk.block.type
      if (!updates[block.type] || !chunk.block.text?.startsWith(block.text)) return
      text = chunk.block.text.slice(block.text.length)
      if (block.type === 'reasoning' && block.sealed && !text) return
    } else if (chunk.type === 'text-delta') {
      block.type = 'text'
      text = chunk.text
    } else if (chunk.type === 'reasoning-delta') {
      block.type = 'reasoning'
      if (block.startMs == null && Number.isFinite(time) && time > 0) block.startMs = time
      if (Number.isFinite(time) && time > 0) block.lastMs = time
      text = chunk.text
    } else return
    const thought = block.type === 'reasoning'
    const endMs = block.endMs ?? (thought && block.closed && block.startMs && time > block.startMs ? time : undefined)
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
    if (live) {
      flushRate(session, attempt, attempt.rateLastTime, true)
      attempts.delete(session)
    }
    const queue = []
    for (const [index, block] of message.content.entries()) {
      if (!updates[block.type] || !block.text) continue
      const sent = blocks[index]
      const streamed = sent?.type === block.type && sent.text
      let span
      if (block.type === 'reasoning') {
        span = streamed && sent.sealed
          ? { index, startMs: sent.startMs, endMs: sent.endMs }
          : committedSpan(Array.isArray(stream) ? stream : [], index, block.text)
      }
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
    const capriThought = next.sessionUpdate === updates.reasoning
      ? { index: next.index, ...(next.span?.startMs && next.span?.endMs ? { startMs: next.span.startMs, endMs: next.span.endMs } : {}) }
      : undefined
    return { ...frame, params: { ...frame.params, ...(capriThought ? { capriThought } : {}),
      update: { ...update, messageId: next.messageId, content: { type: 'text', text } } } }
  }
}
