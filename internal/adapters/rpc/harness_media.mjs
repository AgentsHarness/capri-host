import { createHash } from 'node:crypto'
import { constants } from 'node:fs'
import { open, realpath } from 'node:fs/promises'
import { basename, extname, join, resolve, sep } from 'node:path'
import { moduleFor, mount, required, scoped, service } from './harness_services.mjs'

const mediaLimit = 6 * 1024 * 1024

export async function registerDeliverables(ctx, agent) {
  const tools = scoped(ctx, agent, 'tools')
  if (!tools.get('present', agent)) await mount(ctx, 'dsh-tool-present', { maxFiles: 8 })
  if (process.env.DSH_PRIMARY_RUNTIME && !tools.get('load_workspace_dependencies', agent)) {
    await mount(ctx, 'dsh-tool-workspace-dependencies', { source: resolve(process.env.DSH_PRIMARY_RUNTIME) })
  }
}

async function collect(chunks) {
  const parts = []
  let length = 0
  for await (const chunk of chunks) {
    length += chunk.byteLength
    if (length > mediaLimit) throw new Error('输出超过 6 MiB，请缩小范围')
    parts.push(chunk)
  }
  return Buffer.concat(parts)
}

function media(name, mime, bytes) {
  if (bytes.byteLength > mediaLimit) throw new Error('媒体超过 6 MiB，请缩小范围')
  return { name, mime, base64: Buffer.from(bytes).toString('base64') }
}

// Manual tool output has no persisted tool/result event. Resolve only image
// blocks just returned by the scoped tool registry, never a caller-supplied ID.
export async function withToolImages(ctx, result, signal) {
  if (!Array.isArray(result?.content) || result.isError || result.media) return result
  const previews = []
  let remaining = mediaLimit
  for (const block of result.content) {
    const ref = block?.attachment
    if (block?.type !== 'image' || !ref?.mediaType?.startsWith('image/') ||
        !Number.isSafeInteger(ref.bytes) || ref.bytes <= 0 || ref.bytes > remaining) continue
    try {
      const image = await service(ctx, 'attachments').readImage(ref, signal)
      if (image.data.byteLength > remaining) continue
      previews.push(media(ref.name || ref.attachmentId, ref.mediaType, image.data))
      remaining -= image.data.byteLength
    } catch (error) {
      signal.throwIfAborted()
      ctx.logger.warn('Unable to preview tool image: ' + error.message)
    }
  }
  return previews.length ? { ...result, media: previews } : result
}

// Resolve references from the selected Session only, even if the requester
// knows another Session's content hash.
async function attachments(ctx, agent, id, signal, linked) {
  const refs = new Map()
  const links = []
  let branchEntryId, callId, role, text
  function visit(value) {
    if (!value || typeof value !== 'object') return
    if (typeof value.attachmentId === 'string' && Number.isSafeInteger(value.bytes)) {
      refs.set(value.attachmentId, value)
      if (linked && !id) links.push({ ...value, branchEntryId, callId, role, text })
    } else for (const child of Object.values(value)) visit(child)
  }
  for (const event of await agent.session.readEvents()) {
    if (event.type === 'turn/start') branchEntryId = undefined
    if (!['user/message', 'assistant/message', 'tool/result'].includes(event.type)) continue
    const data = event.data
    const message = data.message ?? data.result ?? data
    role = event.type === 'user/message' ? 'user' : 'assistant'
    callId = message.toolCallId ?? data.callId
    text = undefined
    if (linked && !id) {
      if (role === 'user' && data.source?.kind !== 'user') continue
      if (role === 'user' && data.id && !branchEntryId) {
        // Same per-session anchor as branchEntryID on the replayed reply.
        branchEntryId = createHash('sha256').update(agent.id + '\0' + data.id).digest('hex')
      }
      if (event.type !== 'tool/result' && Array.isArray(message.content)) {
        text = message.content.find(block => block.type === 'text')?.text?.trim().slice(0, 160)
      }
    }
    visit(message.content)
  }
  if (!id) return linked ? links : [...refs.values()]
  const ref = refs.get(id)
  if (!ref) throw new Error('当前会话没有该附件')
  if (ref.bytes > mediaLimit) throw new Error('附件超过 6 MiB')
  const api = service(ctx, 'attachments')
  const data = ref.mediaType?.startsWith('image/') ? (await api.readImage(ref, signal)).data : await collect(api.readFileStream(ref, signal))
  return { media: [media(ref.name || id, ref.mediaType ?? 'application/octet-stream', data)] }
}

async function fileAccess(ctx, agent) {
  if (!ctx.get('workspaceFiles')) await mount(ctx, 'dsh-api-workspace-files')
  const api = service(ctx, 'workspaceFiles')
  const scope = { sessionId: agent.id, workspaceRoot: service(ctx, 'sandboxPolicy').resolve({ session: agent.session }).workspaceRoot }
  return { api, scope }
}

async function office(ctx) {
  if (!ctx.get('officeKit')) await mount(ctx, 'dsh-office-kit', { outputDirectory: join(ctx.profileContext.home, 'office-kit', 'outputs') })
  return service(ctx, 'officeKit')
}

// OfficeKit saves outside the session workspace and removes its files when
// the session closes. Copy the result of this call while it is still live.
async function officeFile(kit, result, name, signal) {
  if (result.bytes > mediaLimit) return { ...result, downloadError: '文件超过 6 MiB，请直接在 Host 上打开' }
  const root = await realpath(kit.outputDirectory)
  const path = await realpath(result.path)
  if (!path.startsWith(root + sep) || basename(path) !== name) throw new Error('文档输出路径无效')
  const file = await open(result.path, constants.O_RDONLY | constants.O_NOFOLLOW)
  try {
    const info = await file.stat()
    if (!info.isFile() || info.size !== result.bytes) throw new Error('文档输出已变化')
    const data = await collect(file.createReadStream({ autoClose: false, end: result.bytes, signal }))
    if (data.byteLength !== result.bytes) throw new Error('文档输出已变化')
    return { ...result, media: [media(name, 'application/octet-stream', data)] }
  } finally { await file.close() }
}

async function officeOperation(ctx, agent, input, signal, api, scope) {
  const kit = await office(ctx)
  const path = required(input.path, '文档路径')
  const extension = extname(path).slice(1).toLowerCase()
  const info = await api.readBytes(scope, path, { range: { offset: 0, length: 1 } }, signal)
  const source = {
    key: JSON.stringify([agent.id, info.absolutePath]), version: info.version, bytes: info.bytes,
    async read(signal, maxBytes) {
      if (info.bytes > maxBytes) throw new Error('文档超过处理上限')
      const result = await api.readBytes(scope, path, {}, signal)
      if (result.version !== info.version || result.data.byteLength > maxBytes || !result.eof ||
          (await api.stat(scope, path, signal)).version !== info.version) throw new Error('文档已变化，请重新打开')
      return { bytes: result.data, version: result.version }
    },
  }
  if (input.action === 'render') {
    const { sheet, range, dpi, renderer, pages } = input
    const result = await kit.renderImages({ extension, source, sheet, range, renderer, dpi, pages,
      maxImages: 8, maxPixels: 8000000, maxDimension: 4096, maxBytes: mediaLimit }, signal)
    const { pageCount, missingFonts, images } = result
    return { pageCount, missingFonts, media: images.map((image, i) => media('page-' + (image.page ?? i + 1) + '.png', 'image/png', image.png)) }
  }
  const format = input.format
  const formats = input.action === 'recalculate' ? ['xlsx', 'ods'] : ['pdf', 'docx', 'odt', 'txt', 'xlsx', 'ods', 'csv', 'pptx', 'odp']
  if (!formats.includes(format)) throw new Error('不支持的文档格式')
  const name = basename(path, extname(path)) + '.' + format
  const request = { extension, format, source, output: { owner: agent.id, name } }
  if (input.action !== 'recalculate' && input.action !== 'convert') throw new Error('不支持的文档操作')
  const result = input.action === 'recalculate' ? await kit.recalculate(request, signal)
    : await kit.convertTo({ ...request, sheet: input.sheet }, signal)
  return officeFile(kit, result, name, signal)
}

// Read only this live session. DSH resolves the log, descendants and
// attachment references through its own stores.
async function exportSession(ctx, agent, input, signal) {
  const writer = await moduleFor(ctx, 'dsh-session-log-export')
  if (input.action === 'markdown') {
    const snapshot = await service(ctx, 'sessionQuery').readSession(agent.id)
    const meta = await ctx.sessionPersistence.stat(agent.id, { signal })
    return writer.formatSessionMarkdown(snapshot.events, meta?.location?.path)
  }
  const deps = writer.sessionLogExportDeps(ctx)
  if (!deps.sessionQuery || !deps.sessionPersistence || !deps.attachments) throw new Error('当前 DSH 缺少日志导出服务')
  await writer.flushLiveSessionLog(deps, agent.id, signal)
  const log = await writer.readSessionLogText(deps.sessionPersistence, agent.id, signal)
  if (log === undefined) throw new Error('当前会话尚未保存日志')
  const zip = writer.streamSessionLogZip(deps, log, agent.id, input.includeDescendants === true,
    writer.DEFAULT_SESSION_LOG_COMPRESSION_LEVEL, signal)
  return { media: [media(writer.sessionLogZipFilename(agent.id), 'application/zip', await collect(zip))] }
}

export async function documents(ctx, agent, input, write) {
  const signal = AbortSignal.timeout(write ? 110000 : 21000)
  if (!write && ['markdown', 'sessionLog'].includes(input.action)) return exportSession(ctx, agent, input, signal)
  if (!write && input.action === 'delivered') {
    const events = await agent.session.readEvents()
    return events.filter(event => event.type === 'deliverables/presented').map(event => ({ seq: event.seq, ...event.data }))
  }
  if (!write && input.action === 'dependencies') {
    if (!process.env.DSH_PRIMARY_RUNTIME) return { configured: false }
    const { resolvePrimaryRuntime } = await moduleFor(ctx, 'dsh-tool-workspace-dependencies')
    return { configured: true, ...await resolvePrimaryRuntime(resolve(process.env.DSH_PRIMARY_RUNTIME)) }
  }
  if (!write && input.action === 'runtime') return { runtime: await (await office(ctx)).discoverRuntime() ?? null }
  if (!write && input.action === 'attachments') return attachments(ctx, agent, input.attachmentId, signal, input.linked)
  const { api, scope } = await fileAccess(ctx, agent)
  if (write) return officeOperation(ctx, agent, input, signal, api, scope)
  const path = required(input.path, '路径')
  switch (input.action) {
    case 'list': return api.list(scope, path, signal)
    case 'stat': return api.stat(scope, path, signal)
    case 'read': return api.read(scope, path, { offset: input.offset, limit: input.limit }, signal)
    case 'download': {
      if ((await api.stat(scope, path, signal)).bytes > mediaLimit) throw new Error('文件超过 6 MiB，请直接在 Host 上打开')
      const result = await api.readBytes(scope, path, {}, signal)
      if (!result.eof) throw new Error('文件超过 6 MiB，请直接在 Host 上打开')
      const type = { '.png': 'image/png', '.jpg': 'image/jpeg', '.jpeg': 'image/jpeg', '.webp': 'image/webp', '.wav': 'audio/wav' }
      return { media: [media(basename(path), type[extname(path).toLowerCase()] ?? 'application/octet-stream', result.data)] }
    }
    default: throw new Error('未知的文档查询')
  }
}

async function synthesis(ctx) {
  if (!ctx.get('textToSpeech')) {
    await mount(ctx, 'dsh-text-to-speech', { defaultProvider: 'deepseek-tts' })
    if (ctx.get('deepseekAuth')) await mount(ctx, 'dsh-text-to-speech-deepseek')
  }
  return service(ctx, 'textToSpeech')
}

async function transcription(ctx) {
  if (!ctx.get('speechToText')) {
    await mount(ctx, 'dsh-experimental-speech-to-text', { defaultProvider: 'auto', autoOrder: ['deepseek-asr', 'sensevoice-local'] })
    if (ctx.get('deepseekAuth')) await mount(ctx, 'dsh-speech-to-text-deepseek')
    await mount(ctx, 'dsh-experimental-speech-to-text-sensevoice', { dataRoot: join(ctx.profileContext.home, 'speech-to-text', 'sensevoice') })
  }
  return service(ctx, 'speechToText')
}

async function translator(ctx) {
  if (!ctx.get('translator')) await mount(ctx, 'dsh-experimental-translator')
  const api = service(ctx, 'translator')
  if (!Number.isSafeInteger(api.maxTextChars) || api.maxTextChars < 2) throw new Error('DSH 翻译服务长度设置无效')
  return api
}

// Send only text explicitly selected in Capri. Split long messages at
// line boundaries without cutting a UTF-16 pair.
async function translate(ctx, agent, input, signal) {
  const provider = required(input.provider, '翻译服务')
  if (provider !== 'google' && provider !== 'bing') throw new Error('请选择 Bing 或 Google 翻译')
  const api = await translator(ctx)
  const targetLanguage = required(input.targetLanguage, '目标语言')
  const { sourceLanguage } = input
  const limit = api.maxTextChars
  let text = required(input.text, '原文')
  const translated = []
  while (text) {
    signal.throwIfAborted()
    let end = Math.min(limit, text.length)
    if (end < text.length) {
      const line = text.lastIndexOf('\n', end - 1)
      if (line > 0) end = line + 1
      else if (text.codePointAt(end - 1) > 0xffff) end--
    }
    const fragment = text.slice(0, end)
    const spec = api.resolve({ provider, sourceLanguage, targetLanguage, text: fragment, sessionId: agent.id })
    translated.push(await api.translate(spec, signal))
    text = text.slice(end)
  }
  return translated.join('')
}

export async function speech(ctx, agent, input, write) {
  const signal = AbortSignal.timeout(110000)
  if (write && input.action === 'translate') return translate(ctx, agent, input, signal)
  if (!write) {
    if (input.action === 'translation') return { providers: ['bing', 'google'], maxTextChars: (await translator(ctx)).maxTextChars }
    if (input.action === 'voices') return (await synthesis(ctx)).snapshot()
    if (input.action === 'providers') return (await transcription(ctx)).snapshot()
    throw new Error('不支持的语音查询')
  }
  if (input.action === 'speak') {
    const api = await synthesis(ctx)
    const spec = api.resolve({ text: required(input.text, '朗读内容'), voice: input.voice })
    const pcm = await collect(api.synthesize(spec, signal))
    return { pcm: { data: pcm.toString('base64'), numChannels: 1, sampleRate: spec.provider.info.audio.sampleRate } }
  }
  const api = await transcription(ctx)
  const providerId = input.providerId
  if (input.action === 'prepare') return api.prepare(required(providerId, '语音提供商'))
  if (input.action === 'cancel') return api.cancelPreparation(required(providerId, '语音提供商'))
  if (input.action !== 'transcribe') throw new Error('未知的语音操作')
  const audio = Buffer.from(required(input.audio, '录音'), 'base64')
  if (audio.byteLength > mediaLimit) throw new Error('录音超过 6 MiB，请缩短录音')
  const spec = api.resolve({ audio, providerId, language: input.language })
  return api.transcribe(spec, signal)
}
