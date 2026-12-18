export function required(value, label) {
  if (typeof value !== 'string' || !value.trim()) throw new Error('缺少' + label)
  return value.trim()
}

export function record(value) {
  if (!value || typeof value !== 'object' || Array.isArray(value)) throw new Error('需要 JSON 对象')
  return value
}

export function isAccount(name) {
  const words = String(name ?? '').replace(/([a-z0-9])([A-Z])/g, '$1-$2')
  return /(?:^|[^a-z0-9])(?:accounts?|billing|balances?|quotas?|credits?|rate[-_ ]?limits?|usage|payments?|subscriptions?)(?:$|[^a-z0-9])/i.test(words)
}
const mcp = name => name.startsWith('mcp__') || ['read_mcp_resource', 'list_mcp_resources', 'list_mcp_resource_templates'].includes(name)
const visible = name => name && !isAccount(name) && !name.startsWith('capri_control_')

function content(result) {
  if (!Array.isArray(result.content)) return result
  const media = []
  const blocks = []
  for (const part of result.content) {
    if (part.type === 'image' && typeof part.data === 'string') {
      const ext = { 'image/png': 'png', 'image/jpeg': 'jpg', 'image/gif': 'gif', 'image/webp': 'webp' }[part.mimeType] ?? 'bin'
      media.push({ name: 'image-' + (media.length + 1) + '.' + ext, base64: part.data, mime: part.mimeType })
    } else blocks.push(part)
  }
  return media.length ? { ...result, content: blocks, media } : result
}

function script(input) {
  const json = JSON.stringify
  const key = () => json(required(input.key, '键'))
  const model = () => json({ provider: required(input.provider, '提供商'), id: required(input.model, '模型') })
  switch (input.action) {
    case 'code': return required(input.code, '脚本')
    case 'store': return 'store(' + key() + ', ' + json(input.value) + '); return load(' + key() + ')'
    case 'load': return 'return load(' + key() + ')'
    case 'delete': return 'store(' + key() + ', undefined); return true'
    case 'classify':
      return 'const result = await models.classify(' + model() + ', ' + json(record(input.context)) + ');' +
        'if (result.stopReason !== "stop") throw new Error(result.errorMessage || result.stopReason); return result'
    case 'images': {
      const data = { input: [{ type: 'text', text: required(input.prompt, '提示') }] }
      return 'const result = await models.generateImages(' + model() + ', ' + json(data) + ', ' + json(record(input.options ?? {})) + ');' +
        'if (result.stopReason !== "stop") throw new Error(result.errorMessage || result.stopReason);' +
        'for (const block of result.output) { if (block.type === "image") image(block); else if (block.text) text(block.text) }'
    }
    default: throw new Error('不支持的脚本操作')
  }
}

// Command contexts have no executeTool(). Obtain a live tool context from
// Pi's loadout for the duration of a user action. The adapter is inactive,
// has no model declaration, and accepts only the in-memory request object.
export function makeTools(pi, command) {
  const name = command.replaceAll('-', '_')
  let adapter
  let codemode
  let labels = new Map()
  let activeRequest
  pi.registerTool({
    name, label: 'Capri', description: 'Capri', exposure: 'model-only', defaultActive: false,
    parameters: { type: 'object', properties: {} },
    prepareLoadout(loadout) {
      adapter = loadout.registered.find(tool => tool.name === name)
      labels = new Map(loadout.registered.filter(tool => tool.name.startsWith('mcp__')).map(tool => [tool.name, tool.label]))
      codemode = loadout.registered.find(tool => tool.name === 'codemode' && loadout.getExposure(tool.name) === 'model-only')
      return { hiddenDeclarations: [name] }
    },
    async execute(id, request, signal, _onUpdate, ctx) {
      if (!request || request !== activeRequest) throw new Error('无效的工具请求')
      const { tool, args } = request
      if (tool === 'codemode') {
        if (!codemode) throw new Error('当前会话没有加载 Codemode')
        const sandbox = Object.create(ctx, {
          tools: { get: () => ctx.tools.filter(entry => visible(entry.name)) },
          executeTool: { value: (name, args, opts) => {
            if (!visible(name)) throw new Error('工具不可用')
            return ctx.executeTool(name, args, opts)
          } },
        })
        return codemode.execute(id, args, signal, undefined, sandbox)
      }
      if (!ctx.tools.some(entry => entry.name === tool)) throw new Error('工具未激活或不允许直接调用')
      const outcome = await ctx.executeTool(tool, args, { signal })
      if (outcome.isError) {
        const reason = outcome.result?.content?.find(item => item.type === 'text')?.text
        throw new Error(reason === 'No assistant message issued this call' ? '请先在此会话完成一轮对话，再使用 Pi 嵌套工具' : reason || 'Pi 工具调用失败')
      }
      return outcome.result
    },
  })
  const list = () => pi.getAllTools().filter(row => visible(row.name) && row.exposure !== 'hidden')
  const capture = () => {
    const before = pi.getActiveTools().filter(value => value !== name)
    adapter = undefined
    try { pi.setActiveTools([...before, name]) }
    finally { pi.setActiveTools(before) }
  }
  const mcpTools = ctx => {
    if (ctx.isIdle() && !activeRequest) capture()
    return list().filter(row => row.name.startsWith('mcp__')).map(row => {
      const server = row.namespace?.aliases?.[0]
      const label = labels.get(row.name)
      const tool = server && label?.startsWith(server + '/') ? label.slice(server.length + 1) : row.name
      return { server, name: tool, native: row.name, description: row.description, inputSchema: row.parameters }
    }).filter(row => row.server && !isAccount(row.name))
  }
  const call = async (ctx, tool, args, signal = AbortSignal.timeout(105000)) => {
    if (!ctx.isIdle() || activeRequest) throw new Error('请等待当前回合结束')
    if (!visible(tool) || !list().some(row => row.name === tool)) throw new Error('当前会话没有这个工具')
    capture()
    if (!adapter) throw new Error('当前 Pi 不支持在命令中调用原生工具')
    activeRequest = { tool, args: record(args) }
    try { return await adapter.execute(name, activeRequest, signal) }
    finally { activeRequest = undefined }
  }
  async function operation(ctx, input, write) {
    const available = () => list().filter(row => !mcp(row.name))
    const active = () => pi.getActiveTools().filter(visible)
    if (!write) {
      if (input.action === 'list') return available().map(({ name, description, exposure, sourceInfo }) => ({ name, description, exposure, source: sourceInfo?.path, active: active().includes(name) }))
      if (input.action === 'models') {
        const kind = required(input.kind, '模型类型')
        if (!['image', 'classifier', 'chat'].includes(kind)) throw new Error('未知的模型类型')
        return (await ctx.modelRegistry.getAvailableOfType(kind)).map(({ provider, name, id }) => ({ provider, name, id }))
      }
      if (input.action === 'read') {
        const row = available().find(entry => entry.name === input.name)
        if (!row) throw new Error('未找到工具')
        return row
      }
      throw new Error('未知的工具查询')
    }
    if (['toggle', 'call'].includes(input.action)) {
      const entry = available().find(row => row.name === input.name)
      if (!entry) throw new Error('当前会话没有这个工具')
      if (input.action === 'toggle') {
        if (!['direct', 'model-only'].includes(entry.exposure) || typeof input.enabled !== 'boolean') throw new Error('无法切换此工具')
        const next = new Set(pi.getActiveTools())
        if (input.enabled) next.add(input.name)
        else next.delete(input.name)
        pi.setActiveTools([...next])
        return active()
      }
      if (entry.name === 'codemode') throw new Error('请使用脚本操作')
      return content(await call(ctx, entry.name, input.args ?? {}))
    }
    return content(await call(ctx, 'codemode', { code: script(input) }))
  }
  return { list, mcpTools, call, operation }
}
