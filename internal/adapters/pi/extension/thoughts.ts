import { randomUUID } from 'node:crypto'

// Pi dispatches to extensions before RPC listeners and appends the finalized
// message afterwards. Keep timing on that message, outside the model blocks.
export function trackThoughts(pi) {
  const blocks = new Map<number, { id: string, startMs?: number, endMs?: number, streamed?: boolean, content?: string }>()
  let openIndex: number | undefined
  pi.on('message_start', () => {
    blocks.clear()
    openIndex = undefined
  })
  pi.on('message_update', ({ assistantMessageEvent: event, message }) => {
    const { type, contentIndex } = event
    if (!Number.isSafeInteger(contentIndex) || contentIndex < 0) return
    // Some providers omit thinking_end. Close on the first frame of the
    // next block so both RPC and history exclude text and tool generation.
    if (openIndex != null && openIndex !== contentIndex && (type.endsWith('_start') || type.endsWith('_delta'))) {
      const previous = blocks.get(openIndex)
      if (previous && !message.content[openIndex]?.redacted) {
        previous.endMs = Date.now()
        if (previous.streamed) {
          event.capriThoughtEnd = { id: previous.id, startMs: previous.startMs, endMs: previous.endMs }
        }
      }
      openIndex = undefined
    }
    if (type !== 'thinking_start' && type !== 'thinking_delta' && type !== 'thinking_end') return
    if (event.redacted || message.content[contentIndex]?.redacted) {
      event.capriThought = { redacted: true }
      blocks.delete(contentIndex)
      if (openIndex === contentIndex) openIndex = undefined
      return
    }
    let block = blocks.get(contentIndex)
    if (!block || type === 'thinking_start') {
      block = { id: randomUUID() }
      blocks.set(contentIndex, block)
    }
    if (type === 'thinking_start' || (type === 'thinking_delta' && block.startMs == null)) {
      block.startMs = Date.now()
      openIndex = contentIndex
    }
    if (type === 'thinking_delta' && event.delta) block.streamed = true
    if (type === 'thinking_end') {
      if (openIndex === contentIndex) openIndex = undefined
      block.content = event.content
      if (block.endMs != null && block.streamed) return
      block.endMs ??= Date.now()
    }
    event.capriThought = { id: block.id, startMs: block.startMs, endMs: block.endMs, streamed: block.streamed }
  })
  pi.on('message_end', ({ message }) => {
    if (message.role !== 'assistant' || !blocks.size) return
    const spans: Record<number, { id: string, startMs: number, endMs: number }> = {}
    for (const [index, block] of blocks) {
      const part = message.content[index]
      if (part?.type !== 'thinking' || part.redacted || !part.thinking) continue
      if (block.content != null && part.thinking !== block.content) continue
      const { id, startMs } = block
      const endMs = block.endMs ?? Date.now()
      if (startMs && endMs && endMs > startMs) spans[index] = { id, startMs, endMs }
    }
    blocks.clear()
    if (Object.keys(spans).length) return { message: { ...message, capriThoughtSpans: spans } }
  })
}
