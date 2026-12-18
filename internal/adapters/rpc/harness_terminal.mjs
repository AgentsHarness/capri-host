import { randomUUID } from 'node:crypto'
import { dataOnly, moduleFor, mount, record, required, scoped, service } from './harness_services.mjs'
import { runTool } from './harness_tools.mjs'

async function terminals(ctx, agent) {
  if (!scoped(ctx, agent, 'terminals')) {
    await mount(ctx, 'dsh-terminal')
    await mount(ctx, 'dsh-terminal-bash', { shellDialect: process.platform === 'win32' ? 'pwsh' : 'bash' })
    await mount(ctx, 'dsh-tool-terminal')
  }
  return scoped(ctx, agent, 'terminals')
}

// The terminal service checks the exact Agent owner on every operation.
export async function terminal(ctx, agent, input, write) {
  if (input.action?.startsWith('panel')) return panelTerminal(ctx, agent, input, write)
  if (!write && input.action === 'list' && input.activeOnly && !scoped(ctx, agent, 'terminals')) return []
  const api = await terminals(ctx, agent)
  const id = input.streamId
  const handle = row => ({ kind: 'terminal', streamId: row.sessionId, label: row.name ?? row.type, active: row.status.kind === 'running' })
  if (!write) {
    if (input.action === 'list') {
      if (!id) return api.list(agent).map(handle)
      const row = api.list(agent).find(row => row.sessionId === id)
      if (!row) throw new Error('未找到会话终端')
      const result = api.read(agent, id, { count: 500 })
      return { ...handle(row), output: result.text, result: row.status.kind === 'exited' ? row.status : undefined }
    }
    if (input.action === 'read') return api.read(agent, required(id, '终端 ID'), { offset: input.offset, count: input.count })
    if (input.action === 'details') return api.list(agent)
    throw new Error('未知的终端查询')
  }
  if (input.action === 'open') {
    const row = await api.spawn(agent, { type: input.type ?? 'shell', name: input.name, cwd: input.directory }, AbortSignal.timeout(20000))
    return handle(row)
  }
  required(id, '终端 ID')
  switch (input.action) {
    case 'input': {
      if (typeof input.text !== 'string' && !input.newline) throw new Error('请输入内容')
      const op = api.startSend(agent, id, { text: input.text ?? '', submit: input.newline === true, signal: AbortSignal.timeout(60000) })
      // Long-running foreground programs must still accept interrupts and reads.
      void op.done.catch(error => ctx.logger.warn('terminal: ' + error.message))
      return { kind: 'terminal', streamId: id }
    }
    case 'signal':
      if (!['SIGINT', 'SIGTERM', 'SIGTSTP', 'SIGHUP', 'SIGKILL'].includes(input.signal)) throw new Error('未知终端信号')
      return api.signal(agent, id, input.signal)
    case 'close': return { closed: await api.kill(agent, id, 'Capri') }
    default: throw new Error('未知的终端操作')
  }
}

// Authorize the native tools in the requesting Agent's scope. The terminal
// backend registry is shared so each such mount needs a unique type.
const panelAccess = new WeakMap()
async function allowPanel(ctx, agent, enabled) {
  if (typeof enabled !== 'boolean') throw new Error('缺少终端授权状态')
  const tools = scoped(ctx, agent, 'tools')
  if (enabled && !tools.get('user_terminal_list', agent)) {
    await terminals(ctx, agent)
    const mod = await moduleFor(ctx, 'dsh-terminal-panel')
    const fiber = agent.ctx.plugin(mod.default ?? mod, { backendType: 'panel-' + agent.id, readUserTerminals: true })
    try { await fiber.await() } catch (error) { await fiber.dispose(); throw error }
    panelAccess.set(agent, fiber)
  } else if (!enabled && panelAccess.has(agent)) {
    await panelAccess.get(agent).dispose()
    panelAccess.delete(agent)
  }
  const readable = !!tools.get('user_terminal_list', agent)
  if (readable !== enabled) throw new Error('请检查 DSH 已加载的用户终端工具配置')
  return { enabled: readable }
}

// User terminals have their own native owner and screen buffer.
async function panelTerminal(ctx, agent, input, write) {
  if (agent.session.header.origin === 'subagent') throw new Error('子代理无法访问用户终端')
  if (!write && input.action === 'panelList' && input.activeOnly) {
    const rows = ctx.get('terminalController')?.list(agent.id) ?? []
    return { tools: panelAccess.has(agent), items: rows.filter(row => row.state === 'running').map(row => ({
      kind: 'panelTerminal', streamId: row.id, active: true, label: row.title,
    })) }
  }
  if (!ctx.get('terminalController')) await mount(ctx, 'dsh-api-terminal-controller')
  const api = service(ctx, 'terminalController')
  const signal = AbortSignal.timeout(16000)
  const handle = row => ({ kind: 'panelTerminal', streamId: row.id, active: row.state === 'running',
    label: row.title, control: row.control, cwd: row.cwd, error: row.error, exitCode: row.exitCode })
  if (!write && input.action === 'panelShells') return api.shells(agent, signal)
  if (!write && input.action === 'panelList' && !input.streamId) return api.list(agent.id).map(handle)
  if (write && input.action === 'panelOpen') {
    if (typeof api.terminal !== 'function') throw new Error('DSH 当前版本无法连接用户终端')
    const request = { id: randomUUID(), cols: input.cols ?? 100, rows: input.rows ?? 30, shellPath: input.shellPath }
    return handle(await api.create(agent, request, signal))
  }
  if (write && input.action === 'panelTools') return allowPanel(ctx, agent, input.enabled)
  const id = required(input.streamId, '用户终端 ID')
  const row = api.list(agent.id).find(item => item.id === id)
  if (!row) throw new Error('当前会话没有这个用户终端')
  if (!write) {
    if (input.action === 'panelDetails') return { ...row, activity: await api.inspectActivity(agent, id) }
    if (input.action !== 'panelList' && input.action !== 'panelRead') throw new Error('未知的用户终端查询')
    const screen = await api.readScreen(agent, id, { offset: input.offset ?? 0, count: input.count ?? 500, maxBytes: 256 * 1024 })
    if (input.action === 'panelRead') return screen
    return { ...handle(row), output: screen.text, result: row.exitCode == null ? undefined : { exitCode: row.exitCode } }
  }
  switch (input.action) {
    case 'panelRename': api.rename(agent, id, required(input.title, '标题')); return { renamed: true }
    case 'panelClose': await api.close(agent, id); return { closed: true }
    case 'panelReturn': return api.handBack(agent, id, input.confirmed === true)
    case 'panelResize': case 'panelInput': {
      if (typeof api.terminal !== 'function') throw new Error('DSH 当前版本无法连接用户终端')
      if (input.action === 'panelInput' && typeof input.text !== 'string' && !input.newline) throw new Error('请输入内容')
      const command = input.action === 'panelResize' ? { type: 'resize', cols: input.cols, rows: input.rows }
        : { type: 'write', typed: true, data: (input.text ?? '') + (input.newline ? '\r' : '') }
      // ACP has no Typert uplink. Feed one frame to the native, owner-checked
      // screen attachment, then wait for its sequence acknowledgement.
      async function* frames() { yield { ...command, sequence: 1 } }
      const stream = api.terminal(agent, id).attach(frames(), api.environment(agent, signal), signal)
      for await (const frame of stream) {
        if (frame.type !== 'ack' || frame.sequence !== 1) continue
        if (frame.refusal) throw new Error('用户终端拒绝输入 ' + frame.refusal)
        return handle(row)
      }
      throw new Error('用户终端已断开')
    }
    default: throw new Error('未知的用户终端操作')
  }
}

export async function hosts(ctx, agent, input, write) {
  if (!ctx.get('execHosts')) await mount(ctx, 'dsh-exec-host')
  if (!ctx.get('toolExecHosts')) await mount(ctx, 'dsh-tool-exec-host', { style: 'switch', allowHostSwitch: false })
  const api = service(ctx, 'toolExecHosts')
  const entries = () => ({ hosts: api.hosts(), selection: api.selectionOf(agent.session) ?? { host: api.localAlias } })
  if (!write) {
    if (input.action === 'list') return entries()
    if (input.action === 'ssh') return sshSources(ctx).map(entry => ({ id: entry.options.id, file: entry.options.config?.file, hosts: entry.options.config?.hosts }))
    throw new Error('未知的主机查询')
  }
  const editor = service(ctx, 'configEditor')
  switch (input.action) {
    case 'discover': {
      const config = { hosts: input.hosts ?? [], handlePrefix: input.handlePrefix ?? 'ssh-' }
      if (input.file) config.file = input.file
      if (input.ssh) config.ssh = record(input.ssh)
      const id = required(input.id, '配置 ID')
      if (!/^[a-z0-9_-]+$/i.test(id)) throw new Error('配置 ID 无效')
      dataOnly(config)
      const existing = sshSources(ctx).find(entry => entry.options.id === id)
      if (!existing) await editor.insert({ id, name: sshPlugin, config })
      else await editor.edit(existing, previous => ({ ...previous, ...config }))
      break
    }
    case 'remove': {
      const entry = sshSources(ctx).find(entry => entry.options.id === input.id)
      if (!entry) throw new Error('找不到可移除的配置')
      await editor.remove(entry)
      break
    }
    case 'inspect': {
      const host = required(input.host, '主机名')
      // The local alias belongs to toolExecHosts. Only remote hosts have
      // a daemon registered in execHosts to query for capabilities.
      if (host === api.localAlias) return api.hosts().find(entry => entry.local)
      const registry = service(ctx, 'execHosts')
      return registry.capabilities(registry.handle(host), { signal: AbortSignal.timeout(35000) })
    }
    case 'local': case 'select':
      await api.set(agent.session, input.action === 'local' ? undefined : { host: required(input.host, '主机名'), cwd: required(input.directory, '远程目录') })
      await ctx.sessions.flush(agent.session)
      break
    default: throw new Error('未知的执行主机操作')
  }
  return entries()
}

const sshPlugin = '@deepseek-ai/dsh-exec-host-ssh-config'
function sshSources(ctx) {
  return service(ctx, 'configEditor').entries().filter(entry => entry.options.name === sshPlugin)
}

export async function workflow(ctx, agent, input, write) {
  if (write && input.action === 'run') {
    const meta = { name: required(input.name, '工作流名称'), description: required(input.description, '说明') }
    if (input.phases) meta.phases = input.phases
    return runTool(ctx, agent, 'workflow', { meta, script: required(input.script, '工作流脚本'), args: record(input.args ?? {}),
      run_in_background: input.background ?? true }, AbortSignal.timeout(110000))
  }
  const jobs = service(ctx, 'jobs')
  const owned = jobs.list(agent.id).filter(job => job.owner === agent.id && job.kind === 'workflow')
  if (!write && input.action === 'jobs') return owned.map(({ id, label, status, progress }) => ({ id, label, status, progress }))
  const id = required(input.jobId, '任务 ID')
  const job = owned.find(job => job.id === id)
  if (!job) throw new Error('当前会话未找到此工作流任务')
  if (write && input.action === 'stop') return jobs.kill(id, agent.id)
  if (!write && input.action === 'output') return jobs.readAt(id, input.offset ?? 0, agent.id)
  throw new Error('未知的工作流操作')
}
