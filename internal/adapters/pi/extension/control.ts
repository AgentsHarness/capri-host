import { randomUUID } from 'node:crypto'
import { join } from 'node:path'
import { pathToFileURL } from 'node:url'
import { getAgentDir, getPackageDir, ProjectTrustStore, SettingsManager } from '@earendil-works/pi-coding-agent'
import { makeTools } from './tools'
import { routing, settings } from './config'
import { resources } from './resources'
import { mcp } from './mcp'
import { session } from './session'
import { trackThoughts } from './thoughts'

// Resolve Pi's own SDK modules from its installation rather than the project.
// Optional modules are loaded only by the action that needs them.
async function sdk(module: string) {
  const path = join(getPackageDir(), 'dist', module + '.js')
  return import(pathToFileURL(path).href)
}

export default function control(pi) {
  trackThoughts(pi)
  const command = 'capri-control-' + randomUUID()
  const agentDir = getAgentDir()
  const trust = new ProjectTrustStore(agentDir)
  const tools = makeTools(pi, command)
  const routeModel = routing(pi)
  const mcpRequest = mcp(pi)
  const ready = 'capri-control-ready'
  let pending = false
  pi.on('session_start', (_event, ctx) => { ctx.ui.setStatus(ready, command) })
  pi.on('session_shutdown', (_event, ctx) => { ctx.ui.setStatus(ready, undefined) })

  async function run(ctx, route, input) {
    const env = { pi, ctx, sdk, agentDir, trust, tools, routeModel, settings: () => SettingsManager.create(ctx.cwd, agentDir, { projectTrusted: ctx.isProjectTrusted() }) }
    switch (route) {
      case 'tools/read': case 'tools/manage': return tools.operation(ctx, input, route === 'tools/manage')
      case 'settings/read': case 'settings/manage': return settings(env, input, route === 'settings/manage')
      case 'packages/read': case 'packages/manage': case 'skills/list': case 'plugins/list': return resources(env, route, input)
      case 'mcp/list': case 'mcp/read-resource': case 'mcp/call': case 'mcp/auth': case 'mcp/manage': return mcpRequest(env, route, input)
      case 'session/manage': case 'session/import': return session(env, route, input)
    }
    throw new Error('当前 Pi 版本不支持此操作')
  }

  pi.registerCommand(command, {
    description: 'Capri private controls',
    handler: async (nonce, ctx) => {
      if (!/^[a-zA-Z0-9]{20,64}$/.test(nonce)) return
      const ui = ctx.ui
      const key = command + ':' + nonce
      const data = await ui.input(key, undefined, { timeout: 5000 })
      if (!data) return
      const { sessionId, route, input } = JSON.parse(data)
      if (sessionId !== ctx.sessionManager.getSessionId()) return
      if (pending) { ui.setStatus(key, JSON.stringify({ sessionId, route, error: 'Pi 正在处理其他操作' })); return }
      pending = true
      try {
        const value = await run(ctx, route, input)
        const result = JSON.stringify({ sessionId, route, value: value ?? {} })
        if (Buffer.byteLength(result) > 12 * 1024 * 1024) throw new Error('Pi 结果超过 12 MiB，请缩小范围')
        ui.setStatus(key, result)
      } catch (error) {
        ui.setStatus(key, JSON.stringify({ sessionId, route, error: error instanceof Error ? error.message : String(error) }))
      } finally { pending = false }
    },
  })
}
