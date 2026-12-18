import { moduleFor, mount, page, record, required, scoped, service } from './harness_services.mjs'
import { runTool } from './harness_tools.mjs'

async function forge(ctx) {
  if (!ctx.get('forge')) {
    await mount(ctx, 'dsh-experimental-forge')
    await mount(ctx, 'dsh-experimental-forge-github')
    await mount(ctx, 'dsh-forge-gitlab')
  }
  return service(ctx, 'forge')
}

function feedbackValue(result) {
  if (result.ok) return result.value
  const errors = { 'version-conflict': '评价已变更，请重新获取版本', 'target-not-found': '当前会话中找不到这条助手消息',
    'note-too-large': '评价内容超出长度限制', 'note-blank': '评价备注不能为空白' }
  throw new Error(errors[result.error.code] ?? '提交反馈失败：' + result.error.code)
}

async function feedback(ctx, agent, input, write) {
  const sessionId = agent.id
  const { category } = input
  if (category !== undefined) {
    const { FEEDBACK_CATEGORIES } = await moduleFor(ctx, 'dsh-command-feedback')
    if (!FEEDBACK_CATEGORIES.includes(category)) throw new Error('不支持的反馈类型')
  }
  if (write && input.action === 'session') {
    const result = await service(ctx, 'sessionFeedback').record({ sessionId, category, text: required(input.text, '反馈内容') })
    await ctx.sessions.flush(agent.session)
    return feedbackValue(result)
  }
  if (!ctx.get('messageFeedback')) await mount(ctx, 'dsh-message-feedback', { maxNoteBytes: 8192 })
  const api = service(ctx, 'messageFeedback')
  if (!write && input.action === 'feedback') return feedbackValue(await api.list({ sessionId }))
  if (!write && input.action === 'messages') {
    const { deriveEventMessage, isAppendSurfaceEvent } = await moduleFor(ctx, 'dsh-session/types')
    const events = await agent.session.readEvents()
    const messages = events.filter(e => e.type === 'assistant/message' && isAppendSurfaceEvent(e))
      .map(e => deriveEventMessage(e)).filter(Boolean).reverse()
    const result = page(messages, input)
    return { ...result, items: result.items.map(({ id, content }) => ({ messageId: id,
      preview: content.filter(block => block.type === 'text').map(block => block.text).join(' ').slice(0, 240) })) }
  }
  if (!write) throw new Error('不支持的反馈查询')
  const messageId = required(input.messageId, '消息 ID')
  if (input.action === 'unrate') return feedbackValue(await api.delete({ sessionId, messageId, ifVersion: required(input.ifVersion, '反馈版本') }))
  if (input.action !== 'rate') throw new Error('不支持的反馈操作')
  const { rating, note, ifVersion = null } = input
  if (!['positive', 'negative'].includes(rating)) throw new Error('请选择评价')
  return feedbackValue(await api.put({ sessionId, messageId, rating, note, category, ifVersion }))
}

export async function review(ctx, agent, input, write) {
  const signal = AbortSignal.timeout(write ? 110000 : 21000)
  if (['session', 'messages', 'feedback', 'rate', 'unrate'].includes(input.action)) return feedback(ctx, agent, input, write)
  if (write && input.action === 'ralph') {
    if (!scoped(ctx, agent, 'tools').get('ralph', agent)) await mount(ctx, 'dsh-tool-ralph', { subagentProvider: 'spawn', maxRounds: 64 })
    const args = { objective: required(input.objective, '目标'), maxRounds: input.maxRounds ?? 5 }
    return runTool(ctx, agent, 'ralph', args, signal)
  }
  if (write && ['enter', 'exit'].includes(input.action)) {
    if (!ctx.get('worktrees')) await mount(ctx, 'dsh-experimental-worktree')
    if (!scoped(ctx, agent, 'tools').get('enter_worktree', agent)) await mount(ctx, 'dsh-experimental-tool-worktree')
    const args = input.action === 'enter' ? { name: input.name, from: input.from } : {}
    return runTool(ctx, agent, input.action + '_worktree', args, signal)
  }
  const api = await forge(ctx)
  if (!write && input.action === 'providers') return [api.describe('github'), api.describe('gitlab')].filter(Boolean)
  const url = required(input.url, '仓库或合并请求地址')
  if (!write && ['find', 'ready'].includes(input.action)) {
    const repo = api.repositoryFromRemote(url)
    if (!repo) throw new Error('无法识别仓库地址')
    if (input.action === 'ready') return api.readiness(repo, signal)
    return api.findByHead(repo, required(input.branch, '分支'), signal)
  }
  const ref = api.changeRequestFromUrl(url)
  if (!ref) throw new Error('请填写已连接 GitHub 或 GitLab 的 PR / MR 地址')
  const head = () => required(input.headSha, '审查提交 SHA')
  if (!write) {
    switch (input.action) {
      case 'description': return api.readDescription(ref, signal)
      case 'checks': return api.fetchChecks(ref, signal)
      case 'activity': return api.readActivity(ref, signal)
      case 'diff': return api.diff(ref, head(), signal)
      case 'review': return api.readReview(ref, head(), signal)
      case 'viewed': return api.viewedFiles(ref, head(), signal)
      case 'file': return api.fileText(ref, head(), required(input.path, '文件路径'), signal)
      default: throw new Error('未知的审查查询')
    }
  }
  switch (input.action) {
    case 'comment': return api.addComment(ref, required(input.body, '评论'), signal)
    case 'submit': {
      if (!['comment', 'approve', 'request-changes'].includes(input.event)) throw new Error('请选择审查意见')
      return api.submitReview(ref, { kind: 'review', headSha: head(), event: input.event, body: input.body ?? '', comments: input.comments ?? [] }, signal)
    }
    case 'state':
      if (!['ready', 'draft', 'close', 'reopen'].includes(input.change)) throw new Error('合并请求状态无效')
      return api.changeState(ref, input.change, signal)
    case 'sync': case 'merge': case 'autoMerge': {
      if (input.action === 'autoMerge' && input.enabled === false) return api.setAutoMerge(ref, { enabled: false }, signal)
      const request = { method: input.method, headSha: head() }
      if (!['merge', 'rebase', 'squash'].includes(input.method)) throw new Error('合并方式无效')
      if (input.action === 'sync') return api.updateBranch(ref, request, signal)
      if (input.action === 'merge') return api.merge(ref, request, signal)
      return api.setAutoMerge(ref, { ...request, enabled: true }, signal)
    }
    default: throw new Error('未知的审查操作')
  }
}

// Forward only operations actually published by the configured native
// provider. Computer access remains under the provider's approval policy.
export async function browser(ctx, agent, input, write) {
  const tools = scoped(ctx, agent, 'tools')
  const allowed = () => tools.getAll(agent).filter(tool => /^(?:cua|browser|stagehand|computer_use|lsp)(?:_|$)/i.test(tool.name))
  const inventory = () => ({ provider: ctx.get('computerUse')?.providerName, platform: process.platform,
    tools: allowed().map(tool => ({ name: tool.name, description: tool.description, inputSchema: tool.parameters })) })
  if (!write && input.action === 'list') return inventory()
  if (write && input.action === 'enable') {
    const platform = { darwin: 'dsh-cua-macos', win32: 'dsh-cua-windows' }[process.platform]
    if (!platform) throw new Error('此平台未安装 DSH 原生电脑操作服务')
    if (!ctx.get('computerUse')) await mount(ctx, 'dsh-computer-use')
    if (!ctx.get('computerUse').providerName) await mount(ctx, platform, { agentPreset: false, screenshotTarget: { longEdge: 2048, maxBytes: 2097152 } })
    return inventory()
  }
  if (write && input.action === 'call' && allowed().some(tool => tool.name === input.name)) {
    return runTool(ctx, agent, input.name, record(input.args), AbortSignal.timeout(110000))
  }
  throw new Error('当前会话未提供该操作，请先查看已加载的工具')
}
