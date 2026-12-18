import { link, lstat, mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { basename, join, resolve } from 'node:path'
import { SessionManager } from '@earendil-works/pi-coding-agent'
import { required } from './tools'

async function importSession({ ctx }, input) {
  const path = resolve(ctx.cwd, required(input.path, 'JSONL 路径'))
  const source = await lstat(path)
  if (!source.isFile() || !path.toLowerCase().endsWith('.jsonl') || source.size > 128 * 1024 * 1024) throw new Error('请选择 128 MiB 以内的 Pi JSONL 会话')
  // Pi normally recovers truncated logs by skipping malformed rows. Reject
  // those before importing, so a partial copy cannot look like a full import.
  const lines = (await readFile(path, 'utf8')).trim().split(/\r?\n/).filter(line => line.trim())
  if (lines.length < 2) throw new Error('文件中没有会话记录')
  const ids = new Set()
  for (const [index, line] of lines.entries()) {
    const row = JSON.parse(line)
    if (!index) {
      if (row?.type !== 'session' || !row.id || !row.cwd || row.version > 3) throw new Error('无效的 Pi 会话头或不支持的版本')
      continue
    }
    if (typeof row?.type !== 'string' || row.type === 'session' || (row.id && ids.has(row.id)) ||
      (row.parentId != null && !ids.has(row.parentId))) throw new Error('无效的 Pi 记录，行 ' + (index + 1))
    ids.add(row.id)
  }
  const directory = ctx.sessionManager.getSessionDir()
  await mkdir(directory, { recursive: true })
  const stage = await mkdtemp(join(directory, '.capri-import-'))
  try {
    const imported = SessionManager.forkFrom(path, ctx.cwd, stage, { id: input.newId })
    const created = imported.getSessionFile()
    if (imported.getSessionId() !== input.newId || !created || imported.getEntries().length < lines.length - 1) throw new Error('无法核对导入后的会话')
    const target = join(directory, basename(created))
    await link(created, target)
    return { id: imported.getSessionId(), cwd: imported.getCwd(), path: target }
  } finally { await rm(stage, { recursive: true, force: true }) }
}

async function share({ ctx, sdk, pi }, destination, serialize) {
  const { createShareTrailingEntries } = await sdk('modes/interactive/session-share')
  const active = new Set(pi.getActiveTools())
  const state = { systemPrompt: ctx.getSystemPrompt(), tools: pi.getAllTools().filter(tool => active.has(tool.name)) }
  const data = serialize(ctx.sessionManager, (parent, timestamp) => createShareTrailingEntries({ state }, parent, timestamp))
  if (destination === 'radius') {
    const { getRadiusGatewayUrl } = await sdk('core/radius')
    const { getAuthCredential } = await sdk('cli/auth-command')
    const token = getAuthCredential(await ctx.modelRegistry.getProviderAuth('radius'))
    if (!token) throw new Error('当前 Pi 尚未配置 Radius 分享服务')
    const url = new URL('/v1/artifacts', getRadiusGatewayUrl())
    url.searchParams.set('visibility', 'organization')
    url.searchParams.set('title', 'Pi session')
    const response = await fetch(url, { method: 'POST', redirect: 'error', headers: { Authorization: 'Bearer ' + token,
      'Content-Type': 'application/x-ndjson' }, body: data, signal: AbortSignal.timeout(95000) })
    if (!response.ok) throw new Error('Radius 分享失败，HTTP ' + response.status)
    const link = (await response.json()).artifact?.canonical_url
    return { url: required(link, 'Radius 分享链接') }
  }
  if (destination !== 'gist') throw new Error('请指定分享位置')
  const dir = await mkdtemp(join(tmpdir(), 'capri-pi-share-'))
  try {
    const file = join(dir, 'session.jsonl')
    await writeFile(file, data, { mode: 0o600 })
    const result = await pi.exec('gh', ['gist', 'create', '--public=false', file], { timeout: 95000 })
    if (result.code !== 0) throw new Error('创建非公开 Gist 失败，请检查 Host 的 gh 配置')
    const url = new URL(result.stdout.trim())
    const id = url.pathname.split('/').pop()
    if (url.protocol !== 'https:' || !id || !/^[a-f0-9]+$/i.test(id)) throw new Error('无法识别 gh 返回的分享链接')
    const { getShareViewerUrl } = await sdk('config')
    return { url: getShareViewerUrl(id), gist: url.href }
  } finally { await rm(dir, { recursive: true, force: true }) }
}

async function report({ ctx, sdk, pi, settings }, input, serialize) {
  const api = await sdk('core/bug-report')
  const transcript = input.includeSession === true
  const session = ctx.sessionManager
  const manager = settings()
  const messages = session.getBranch().filter(entry => entry.type === 'message').map(entry => entry.message)
  const extensions = new Map()
  for (const item of [...pi.getCommands(), ...pi.getAllTools()]) {
    const info = item.sourceInfo
    if (info?.path && info.source && !info.path.includes('capri-pi-')) extensions.set(info.path, { path: info.path, sourceInfo: info })
  }
  const hint = required(input.description, '问题描述')
  const metadata = api.collectBugReportMetadata({ sessionId: session.getSessionId(), cwd: ctx.cwd, hint,
    includeSession: transcript, includeSummary: !!input.summary, messageCount: messages.length,
    model: ctx.model, modelRuntime: ctx.modelRegistry, thinkingLevel: ctx.thinkingLevel,
    extensions: [...extensions.values()], extensionErrors: [], globalSettings: manager.getGlobalSettings(), projectSettings: manager.getProjectSettings() })
  if (metadata.provider) {
    delete metadata.provider.authStatus
    delete metadata.provider.authTypes
    delete metadata.provider.usingOAuth
  }
  const bundle = { metadata, diagnostics: api.collectBugReportDiagnostics(session),
    ...(transcript ? { sessionJsonl: serialize(session) } : {}), ...(input.summary ? { summary: input.summary } : {}) }
  if (input.upload === true) {
    const { uploadBugReport } = await sdk('core/bug-report-upload')
    return uploadBugReport(bundle, { signal: AbortSignal.timeout(100000) })
  }
  const dir = await mkdtemp(join(tmpdir(), 'capri-pi-report-'))
  try {
    const name = api.bugReportArchiveFileName(metadata.id)
    const path = join(dir, name)
    await api.writeBugReportArchive(bundle, path)
    return { media: [{ name, mime: 'application/zip', base64: (await readFile(path)).toString('base64') }] }
  } finally { await rm(dir, { recursive: true, force: true }) }
}

export async function session(env, route, input) {
  if (route === 'session/import') return importSession(env, input)
  const { serializeSessionBranch } = await env.sdk('core/session-export')
  if (input.action === 'jsonl') return serializeSessionBranch(env.ctx.sessionManager)
  if (input.action === 'share') return share(env, input.destination, serializeSessionBranch)
  if (input.action === 'report') return report(env, input, serializeSessionBranch)
  throw new Error('未知的 Pi 会话操作')
}
