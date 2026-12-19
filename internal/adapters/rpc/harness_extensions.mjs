import { randomUUID } from 'node:crypto'
import { link, lstat, mkdir, readdir, rmdir, unlink, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import { dataOnly, isAccount, moduleFor, mount, recordedPreset, required, scoped, service } from './harness_services.mjs'
import { cordis, market } from './harness_market.mjs'
import { presetScheduled } from './harness_automation.mjs'
import { defaultPreset, presetModule, presetRoster } from './harness_presets.mjs'

export async function registerRecommendations(ctx) {
  if (!ctx.get('actionCards')) await mount(ctx, 'dsh-action-cards')
  if (!ctx.get('pluginRecommendations')) await mount(ctx, 'dsh-plugin-recommendations')
  if (![...ctx.loader.entries()].some(row => row.options.name === '@deepseek-ai/dsh-creation-recommendations')) {
    await mount(ctx, 'dsh-creation-recommendations')
  }
}

async function recommendations(ctx, agent, input, write) {
  await registerRecommendations(ctx)
  const api = service(ctx, 'actionCards')
  const { proposals, decisions } = api.view(agent.session)
  const rows = Object.values(proposals).filter(card =>
    card.action === 'create_personalized_page' || (card.action === 'enable_official_plugin' && !isAccount(card.details.name)))
  if (!write && input.action === 'cards') return rows.map(card => ({ ...card, decision: decisions[card.cardId] }))
  const id = required(input.cardId, '推荐卡 ID')
  const card = rows.find(row => row.cardId === id)
  if (!card) throw new Error('本会话没有该推荐卡')
  const plugin = card.action === 'enable_official_plugin'
  if (!write) {
    if (!plugin || input.action !== 'cardPlugin') throw new Error('请选择插件推荐卡')
    const details = await service(ctx, 'pluginRecommendations').describe(agent, id)
    if (details.status === 'refused') throw new Error('当前无法查看该推荐插件 · ' + details.reason)
    return details
  }
  const verbs = plugin ? ['enable', 'approve', 'dismiss'] : ['create', 'undo', 'restore', 'cancel', 'dismiss']
  if (input.action !== 'cardAct' || !verbs.includes(input.verb)) throw new Error('当前卡片不支持此操作')
  const placement = input.verb === 'create' ? { slot: input.slot, customLocation: input.customLocation } : undefined
  const result = await api.act(agent, id, input.verb, placement)
  if (result.status === 'refused') throw new Error('DSH 拒绝推荐卡操作 · ' + result.reason)
  await ctx.sessions.flush(agent.session)
  return result
}

export async function plugins(ctx, agent, input, write) {
  const manager = service(ctx, 'pluginManager')
  const name = input.name
  if (isAccount(name) || isAccount(input.spec)) throw new Error('该插件不在可管理范围内')
  if (input.action?.startsWith('market')) return market(ctx, agent, input, write)
  if (input.action?.startsWith('cordis')) return cordis(ctx, agent, input, write)
  if (input.action?.startsWith('card')) return recommendations(ctx, agent, input, write)
  if (!write) {
    switch (input.action) {
      case 'bundles': return (await manager.listBundles()).filter(row => !isAccount(row.name)).map(row => {
        const { name, version, description, installed, enabled, optional, removable, availability, installTarget, error } = row
        return { name, version, description, installed, enabled, optional, removable, availability, installTarget, error }
      })
      case 'details': return manager.readBundleDetail(required(name, '插件包名'), input.language ?? 'zh')
      case 'inspect': return manager.inspect(required(input.spec, '安装来源'), {}, AbortSignal.timeout(20000))
      case 'versions': return manager.listVersions(required(name, '插件包名'), {}, AbortSignal.timeout(20000))
      case 'registries': return manager.registries()
      case 'inventory': return (await manager.listPlugins()).filter(row => !isAccount(row.moduleName)).map(row => {
        const { entryId, moduleName, enabled, fiberPhase, readOnlyReason } = row
        return { id: entryId, name: moduleName, enabled, fiberPhase, readOnlyReason }
      })
      default: throw new Error('未知的插件查询')
    }
  }
  if (input.action === 'install') {
    const options = { enabled: input.enabled ?? true, saveExact: input.saveExact ?? true, requestId: randomUUID() }
    if (input.approvedBuilds) options.approvedBuilds = input.approvedBuilds
    return manager.installBundle(required(input.spec, '安装来源'), options)
  }
  required(name, '插件名')
  switch (input.action) {
    case 'bundle': case 'toggle': {
      if (typeof input.enabled !== 'boolean') throw new Error('缺少插件启用状态')
      if (input.action === 'bundle') return manager.setBundleEnabled(name, input.enabled)
      const row = (await manager.listPlugins()).find(row => row.entryId === name)
      if (!row || isAccount(row.moduleName) || /(?:^|:)(?:capri-|acp$)/.test(name)) throw new Error('该插件不支持在当前会话中切换')
      return manager.setPluginEnabled(name, input.enabled)
    }
    case 'update': return manager.updateBundle(name, required(input.version, '目标版本'))
    case 'remove': return manager.removeBundle(name)
    default: throw new Error('未知的插件操作')
  }
}

export function watchPresets(ctx) {
  ctx.on('agent/created', async ({ agent }) => {
    const presets = ctx.get('agentPresets')
    if (!presets || agent.session.header.origin === 'subagent' || presets.composedPreset(agent.ctx)) return
    const id = presets.presetForSession(agent.session) ?? agent.session.header.agentPreset ?? defaultPreset(presets)
    if (!id) return
    await presets.mount(agent.ctx, id)
  })
}

export async function presets(ctx, agent, input, write) {
  const api = service(ctx, 'agentPresets')
  const editor = service(ctx, 'configEditor')
  if (!write && input.action === 'list') return { active: await api.remoteComposedPreset(agent), presets: await presetRoster(api) }
  if (write && input.action === 'reset') return service(ctx, 'settings').mutate('agent-preset-registry', [{ op: 'unset', path: ['selectedDefault'] }])
  const id = required(input.id, '预设 ID')
  if (!/^[a-z0-9_-]+$/i.test(id)) throw new Error('预设名称仅支持字母、数字、下划线和连字符')
  if (!write && input.action === 'read') {
    const entry = [...ctx.loader.entries()].find(row => row.options.name === presetModule && row.options.config?.id === id)
    if (!entry) throw new Error('未找到预设配置')
    return entry.options.config
  }
  if (!write) throw new Error('未知的预设查询')
  if (input.action === 'select') {
    const selected = await api.select(agent, id)
    await ctx.sessions.flush(agent.session)
    return { id: selected }
  }
  if (input.action === 'default') {
    const row = await api.resolve(id)
    if (row.broken) throw new Error(row.broken)
    await service(ctx, 'settings').update('agent-preset-registry', { selectedDefault: id })
    return { id: api.defaultId }
  }
  const rowId = 'capri-preset-' + id
  const existing = editor.entries().find(row => row.options.name === presetModule && row.options.id === rowId)
  if (input.action === 'remove') {
    if (!existing || defaultPreset(api) === id || api.composedPreset(agent.ctx) === id) throw new Error('请选用其他预设后再移除此自定义预设')
    for (const { header } of await service(ctx, 'sessionQuery').listSessions()) {
      if (await recordedPreset(ctx, header.id) === id) throw new Error('仍有会话使用此预设，无法移除')
    }
    if (await presetScheduled(id)) throw new Error('仍有日程使用此预设，无法移除')
    await editor.remove(existing)
    return { id, removed: true }
  }
  if (input.action !== 'save' || !Array.isArray(input.plugins)) throw new Error('请提供预设插件列表')
  dataOnly(input)
  const config = { id, name: required(input.name, '预设名称'), plugins: input.plugins }
  if (input.description) config.description = input.description
  for (const plugin of input.plugins) {
    if (typeof plugin?.name !== 'string' || isAccount(plugin.name)) throw new Error('预设插件无效')
  }
  if (existing) await editor.edit(existing, () => config)
  else await editor.insert({ id: rowId, name: presetModule, config })
  return api.resolve(id)
}

async function localFiles(root, name) {
  const dir = join(root, name)
  const info = await lstat(dir).catch(error => { if (error.code !== 'ENOENT') throw error })
  if (info && !info.isDirectory()) throw new Error('仅能管理本地技能目录')
  const enabled = join(dir, 'SKILL.md')
  const disabled = join(dir, 'SKILL.md.disabled')
  const entries = info ? await readdir(dir) : []
  return { dir, enabled, disabled, active: entries.includes('SKILL.md'), inactive: entries.includes('SKILL.md.disabled') }
}

export async function skills(ctx, agent, input, write) {
  const { isSkillName } = await moduleFor(ctx, 'dsh-skill')
  const root = join(ctx.profileContext.home, 'skills')
  if (!write && input.action === 'local') {
    const dirs = await readdir(root, { withFileTypes: true }).catch(error => { if (error.code !== 'ENOENT') throw error; return [] })
    const rows = []
    for (const dir of dirs) {
      if (!dir.isDirectory() || !isSkillName(dir.name)) continue
      const state = await localFiles(root, dir.name)
      if (state.active || state.inactive) rows.push({ name: dir.name, enabled: state.active })
    }
    return rows
  }
  const name = required(input.name, '技能名')
  if (!isSkillName(name)) throw new Error('技能名应由小写字母、数字及单连字符组成')
  if (!write && input.action === 'read') {
    const directory = ctx.get('workingDirectory')
    const host = directory?.host(agent.session)
    const row = await scoped(ctx, agent, 'skills').get(name, { scope: agent, cwd: host?.cwd ?? directory?.get(agent.session), host: host?.id })
    if (!row) throw new Error('找不到可用的技能')
    return row
  }
  if (!write) throw new Error('未知的技能查询')
  const file = await localFiles(root, name)
  if (input.action === 'add') {
    const contents = ['---', 'name: ' + name, 'description: ' + JSON.stringify(required(input.description, '说明')), '---', '', required(input.content, '内容'), ''].join('\n')
    await mkdir(root, { recursive: true })
    await mkdir(file.dir)
    try { await writeFile(file.enabled, contents, { flag: 'wx', mode: 0o600 }) }
    catch (error) { await rmdir(file.dir).catch(() => {}); throw error }
    return { name, enabled: true }
  }
  if (file.active === file.inactive) throw new Error('请检查本地技能目录的 SKILL.md 文件')
  const source = file.active ? file.enabled : file.disabled
  if (!(await lstat(source)).isFile()) throw new Error('仅能管理普通文件')
  if (input.action === 'remove') {
    await unlink(source)
    await rmdir(file.dir).catch(error => { if (error.code !== 'ENOTEMPTY') throw error })
    return { name, removed: true }
  }
  if (input.action !== 'toggle' || typeof input.enabled !== 'boolean') throw new Error('技能操作无效')
  if (file.active !== input.enabled) {
    const target = file.active ? file.disabled : file.enabled
    await link(source, target)
    try { await unlink(source) } catch (error) { await unlink(target).catch(() => {}); throw error }
  }
  return { name, enabled: input.enabled }
}
