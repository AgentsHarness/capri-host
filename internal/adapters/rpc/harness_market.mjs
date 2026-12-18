import { isAccount, mount, required, scoped, service } from './harness_services.mjs'

export async function market(ctx, agent, input, write) {
  const { action, name } = input
  let api = ctx.get('pluginMarket')
  if (!write && action === 'markets') return api?.listIndexes() ?? []
  const url = required(input.url, '市场索引地址')
  if (write && (action === 'marketAdd' || action === 'marketRemove')) {
    if (!api && action === 'marketAdd') {
      const editor = service(ctx, 'configEditor')
      const id = 'capri-plugin-market'
      // The native validator needs a Settings-backed entry. Undo only the
      // empty entry we just created if the first address is rejected.
      await editor.insert({ id, name: '@deepseek-ai/dsh-plugin-market', config: { indexes: [] } })
      const entry = editor.entries().find(row => row.options.id === id)
      try {
        api = service(ctx, 'pluginMarket')
        await api.setIndexes([url])
      } catch (error) {
        if (entry) await editor.remove(entry)
        throw error
      }
    } else {
      if (!api) throw new Error('没有已配置的市场源')
      const urls = api.listIndexes().map(item => item.url)
      if (action === 'marketRemove' && !urls.includes(url)) throw new Error('未找到该市场源')
      await api.setIndexes(action === 'marketAdd' ? [...urls, url] : urls.filter(item => item !== url))
    }
    await registerMarketTool(ctx, agent)
    return api.listIndexes()
  }
  if (write || !api) throw new Error('请先添加市场源')
  switch (action) {
    case 'marketSearch': {
      const { text, labels, category, offset = 0, limit = 25, refresh = false, fetchedAt } = input
      const sort = input.sort === 'published' ? { kind: 'published', direction: 'desc' } : { kind: text ? 'relevance' : 'index' }
      const result = await api.search(url, { text, labels, category, offset, limit, refresh, fetchedAt, sort })
      return { ...result, entries: result.entries.filter(row => !isAccount(row.name)) }
    }
    case 'marketEntry': return api.entry(url, required(name, '插件包名'))
    case 'marketDetail': return api.readEntryDetail(url, required(name, '插件包名'), required(input.version, '版本'), input.language ?? 'zh', { refresh: input.refresh })
    default: throw new Error('不支持的市场查询')
  }
}

export async function registerMarketTool(ctx, agent) {
  if (ctx.get('pluginMarket') && !scoped(ctx, agent, 'tools').get('plugin_market', agent)) await mount(ctx, 'dsh-plugin-market/tools')
}

// The Cordis runner scopes definitions and running versions to one native
// session. Only Host plugins can run on an ACP connection.
export async function cordis(ctx, agent, input, write) {
  if (!ctx.get('dynamicCordisRunner')) await mount(ctx, 'dsh-cordis-host-runner')
  if (!scoped(ctx, agent, 'tools').get('cordis_inspect', agent)) await mount(ctx, 'dsh-tool-cordis')
  const runner = service(ctx, 'dynamicCordisRunner')
  if (!write) {
    const inspect = service(ctx, 'cordisInspect')
    switch (input.action) {
      case 'cordisCatalog': return inspect.list().filter(row => !isAccount(row.id))
      case 'cordisQuery': {
        const provider = required(input.provider, '检查服务')
        const method = required(input.method, '方法名')
        if (isAccount(provider) || isAccount(method)) throw new Error('当前服务不提供此操作')
        return inspect.query('host', provider, method, input.args, agent, AbortSignal.timeout(20000))
      }
      case 'cordisList': return runner.listPlugins(agent)
      case 'cordisRead': return runner.inspectPlugin(agent, required(input.pluginId, '插件 ID'))
      default: throw new Error('未知的 Cordis 查询')
    }
  }
  if (input.action === 'cordisDefine') {
    const plugin = input.pluginId ? { kind: 'existing', pluginId: input.pluginId } : { kind: 'new', idPrefix: input.prefix ?? 'capri' }
    return runner.define({ sessionId: agent.id, plugin, name: required(input.name, '插件名'), purpose: required(input.purpose, '用途'),
      code: { host: required(input.code, 'Host 插件代码') } })
  }
  const id = required(input.pluginId, '插件 ID')
  switch (input.action) {
    case 'cordisRun': {
      const packageId = required(input.packageId, '版本 ID')
      const pkg = runner.inspectPlugin(agent, id).packages.find(item => item.packageId === packageId)
      if (!pkg?.hasHostHalf || pkg.hasClientHalf) throw new Error('请选择本会话中仅在 Host 运行的插件版本')
      return runner.run(agent, id, packageId, input.mode === 'update' ? 'update' : 'run', AbortSignal.timeout(100000))
    }
    case 'cordisStop': return runner.stop(agent, id)
    case 'cordisRemove': return runner.undefine(agent, id)
    default: throw new Error('未知的 Cordis 操作')
  }
}
