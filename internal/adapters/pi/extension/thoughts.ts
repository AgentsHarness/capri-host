import { randomUUID } from 'node:crypto'

// Pi dispatches to extensions before RPC listeners and appends the finalized
// message afterwards. Keep timing on that message, outside the model blocks.
export function trackThoughts(pi) {
  const blocks = new Map<number, { id: string, startMs?: number, endMs?: number, streamed?: boolean, content?: string }>()
  pi.on('message_start', () => blocks.clear())
  pi.on('message_update', ({ assistantMessageEvent: event, message }) => {
    const { type, contentIndex } = event
    if (type !== 'thinking_start' && type !== 'thinking_delta' && type !== 'thinking_end') return
    if (!Number.isSafeInteger(contentIndex) || contentIndex < 0) return
    if (event.redacted || message.content[contentIndex]?.redacted) {
      event.capriThought = { redacted: true }
      blocks.delete(contentIndex)
      return
    }
    let block = blocks.get(contentIndex)
    if (!block || type === 'thinking_start') {
      block = { id: randomUUID() }
      blocks.set(contentIndex, block)
    }
    if (type === 'thinking_start') block.startMs = Date.now()
    if (type === 'thinking_delta' && event.delta) block.streamed = true
    if (type === 'thinking_end') {
      block.endMs = Date.now()
      block.content = event.content
    }
    event.capriThought = { id: block.id, startMs: block.startMs, endMs: block.endMs, streamed: block.streamed }
  })
  pi.on('message_end', ({ message }) => {
    if (message.role !== 'assistant' || !blocks.size) return
    const spans: Record<number, { id: string, startMs: number, endMs: number }> = {}
    for (const [index, block] of blocks) {
      const part = message.content[index]
      if (part?.type !== 'thinking' || part.redacted || !part.thinking || part.thinking !== block.content) continue
      const { id, startMs, endMs } = block
      if (startMs && endMs && endMs > startMs) spans[index] = { id, startMs, endMs }
    }
    blocks.clear()
    if (Object.keys(spans).length) return { message: { ...message, capriThoughtSpans: spans } }
  })
}
