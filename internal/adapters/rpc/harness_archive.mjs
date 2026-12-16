import { realpath, stat } from 'node:fs/promises'
import { isAbsolute, normalize } from 'node:path'

function visible(header) {
  return header?.id && header.cwd && isAbsolute(header.cwd) && !['side', 'subagent'].includes(header.origin)
}

// Read through the persistence service so compressed, inherited and segmented
// logs have the same semantics. No session/resume or writable handles here.
async function read(ctx, id, cwd) {
  const handle = await ctx.sessionPersistence.open(id, 'read')
  try {
    const header = handle.header
    if (!visible(header) || header.id !== id || (normalize(header.cwd) !== normalize(cwd) && await realpath(header.cwd) !== await realpath(cwd))) throw new Error('会话工作区不匹配')
    return (await handle.read(0, undefined)).events
  } finally {
    await handle.close()
  }
}

function previewOf(blocks) {
  const text = blocks.find(block => block.type === 'text' && block.text.trim())?.text
  return text || (blocks.some(block => block.type === 'image') ? '图片' : '')
}

async function summary(ctx, row) {
  const { header, location } = row
  const { id, cwd, createdAt } = header
  const cache = ctx.get('sessionProjections')?.getProjectionsFromCache(header,
    ['title', 'titleInput', 'titleSnapshot', 'sessionListMetadata'])?.values
  const meta = cache?.sessionListMetadata
  let name = cache?.title || cache?.titleSnapshot?.title
  let preview = cache?.titleInput?.first?.text
  let updatedAt = Math.max(createdAt, meta?.lastPromptAt ?? 0, cache?.titleSnapshot?.updatedAt ?? 0)
  if (location?.kind === 'jsonl') {
    const file = await stat(location.path).catch(() => undefined)
    if (file) updatedAt = Math.max(updatedAt, Math.trunc(file.mtimeMs))
  }
  if (!name && !preview || meta?.blank) {
    const events = await read(ctx, id, cwd)
    const first = events.find(event => event.type === 'user/message' && event.data.source?.kind === 'user')
    name = events.findLast(event => event.type === 'session/title')?.data.title || name
    preview = first && previewOf(first.data.content)
    if (!first && !name) return
    updatedAt = Math.max(updatedAt, events.at(-1)?.time ?? 0)
  }
  return { id, cwd, name, preview: preview?.slice(0, 500), createdAt, updatedAt }
}

async function list(ctx) {
  const rows = (await ctx.sessionPersistence.list()).filter(row => visible(row.header))
  const items = []
  // Bound decompression when the native projection cache is cold.
  let cursor = 0
  async function worker() {
    while (cursor < rows.length) {
      const row = rows[cursor++]
      try {
        const item = await summary(ctx, row)
        if (item) items.push(item)
      } catch {
        // An unreadable log must neither block unrelated conversations nor
        // evict an earlier, readable snapshot of this one.
        items.push({ id: row.header.id, cwd: row.header.cwd, unreadable: true })
      }
    }
  }
  await Promise.all(Array.from({ length: Math.min(4, rows.length) }, worker))
  return { items }
}

async function content(ctx, blocks) {
  const result = []
  for (const block of blocks ?? []) {
    if (block.type === 'text' && block.text) result.push({ type: 'text', text: block.text })
    if (block.type !== 'image') continue
    try {
      const stored = await ctx.get('attachments').readImage(block.attachment)
      result.push({ type: 'image', data: Buffer.from(stored.data).toString('base64'), mimeType: stored.ref.mediaType })
    } catch {
      result.push({ type: 'text', text: '[图片已失效]' })
    }
  }
  return result
}

// Project committed conversation events only. Raw inference requests, replay
// state, system prompts and provider credentials stay inside the harness.
async function project(ctx, events) {
  const output = []
  for (const { type, data, time } of events) {
    switch (type) {
      case 'turn/start': output.push({ type, time, turn: data.turn }); break
      case 'turn/end': output.push({ type, time, reason: data.reason?.kind }); break
      case 'user/message':
        if (data.source?.kind === 'user') output.push({ type, time, id: data.id, content: await content(ctx, data.content) })
        break
      case 'assistant/message': {
        const message = data.message
        const model = message.source?.model
        const u = data.usage
        const usage = u && { inputTokens: u.inputTokens, outputTokens: u.outputTokens, cacheReadTokens: u.cacheReadTokens,
          cacheWriteTokens: u.cacheWriteTokens, reasoningTokens: u.reasoningTokens, totalTokens: u.totalTokens }
        output.push({ type, time, model: typeof model === 'string' ? model : model?.id, usage, content: await content(ctx, message.content) })
        break
      }
      case 'tool/call': output.push({ type, time, id: data.callId, name: data.name, args: data.arguments }); break
      case 'tool/result': {
        const message = data.message
        output.push({ type, time, id: message.toolCallId, error: !!message.isError, content: await content(ctx, message.content) })
        break
      }
      case 'command/run':
        if (data.source?.kind === 'user' && !['permission', 'model', 'plan', 'compact'].includes(data.name)) {
          output.push({ type, time, id: data.commandId, name: data.name, args: data.args?.trim() })
        }
        break
      case 'command/done': output.push({ type, time, id: data.commandId, text: data.text, reason: data.kind }); break
    }
  }
  return output
}

export async function archive(ctx, method, { sessionId, cwd }) {
  if (method === '_capri/archive/list') return list(ctx)
  if (method !== '_capri/archive/read') throw new Error('未知历史操作')
  const events = await read(ctx, sessionId, cwd)
  return { sessionId, cwd, events: await project(ctx, events) }
}
