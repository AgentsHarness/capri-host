import { basename, dirname, extname, join, relative, resolve as resolvePath } from 'node:path'
import { lstat, mkdir, readFile, rmdir, writeFile } from 'node:fs/promises'
import { finish, stringList } from './config'
import { isAccount, required } from './tools'

const builtins = ['mcp', 'llama.cpp', 'codemode', 'tool-search']
const resourceTypes = { extensions: 'Extension', skills: 'Skill', prompts: 'PromptTemplate', themes: 'Theme' }

function commands(pi, source) {
  return pi.getCommands().filter(command => command.source === source && !isAccount(command.name) && !command.name.startsWith('capri-control-')).map(command => {
    const { name, description, sourceInfo } = command
    return { name: source === 'skill' ? name.replace(/^skill:/, '') : name, description, path: sourceInfo?.path, scope: sourceInfo?.scope, source, enabled: true }
  })
}

async function createResource(root, input) {
  const name = required(input.name, '名称')
  if (!/^[a-z0-9]+(?:-[a-z0-9]+)*$/.test(name) || name.length > 64 || isAccount(name)) throw new Error('名称应由小写字母、数字和单连字符组成')
  const description = required(input.description, '说明')
  const body = required(input.content, '内容')
  const skill = input.kind === 'skills'
  if (!skill && input.kind !== 'prompts') throw new Error('请选择技能或提示模板')
  const path = skill ? join(root, 'skills', name, 'SKILL.md') : join(root, 'prompts', name + '.md')
  const folder = join(root, input.kind)
  await mkdir(folder, { recursive: true })
  if (skill) await mkdir(join(folder, name))
  try {
    const frontmatter = ['---', ...(skill ? ['name: ' + name] : []), 'description: ' + JSON.stringify(description), '---', '', body, '']
    await writeFile(path, frontmatter.join('\n'), { flag: 'wx', mode: 0o600 })
  } catch (error) {
    if (skill) await rmdir(join(folder, name)).catch(() => {})
    throw error
  }
  return { name, path, reload: true }
}

async function sourceText(rows, input) {
  const row = rows.find(entry => entry.name === input.name)
  if (!row?.path) throw new Error('没有找到当前会话的资源')
  const file = await lstat(row.path)
  if (!file.isFile() || file.size > 1024 * 1024) throw new Error('请在 Host 上查看该文件')
  return { ...row, content: await readFile(row.path, 'utf8') }
}

function withOverride(entries, path, enabled) {
  const paths = entries.filter(value => value !== '+' + path && value !== '-' + path)
  paths.push((enabled ? '+' : '-') + path)
  return paths
}

// Pi resolves package resources before top-level paths. Their overrides
// belong to the package, relative to its root, not to the global path list.
async function togglePackage(env, manager, row, input) {
  const { metadata, path } = row
  const { kind, enabled, local } = input
  const root = metadata.packageRoot
  if (!root || path === root) throw new Error('请通过安装或移除扩展包管理这个独立入口')
  const inherited = local && metadata.scope === 'user'
  const settings = local ? manager.getProjectSettings() : manager.getGlobalSettings()
  const packages = [...(settings.packages ?? [])]
  let source = metadata.source
  if (inherited) {
    const { isLocalPath } = await env.sdk('utils/paths')
    if (isLocalPath(source)) source = relative(join(env.ctx.cwd, '.pi'), root) || '.'
  }
  let index = packages.findIndex(pkg => (typeof pkg === 'string' ? pkg : pkg.source) === source)
  if (index < 0) {
    if (!inherited) throw new Error('找不到该资源所属的扩展包')
    index = packages.push({ source, autoload: false }) - 1
  }
  const existing = packages[index]
  const pkg = typeof existing === 'string' ? { source } : { ...existing }
  // An explicitly empty list disables every sibling in this resource type.
  const entries = pkg[kind]?.length === 0 && pkg.autoload !== false ? ['!**'] : pkg[kind] ?? []
  pkg[kind] = withOverride(entries, relative(root, path), enabled)
  packages[index] = pkg
  if (local) manager.setProjectPackages(packages)
  else manager.setPackages(packages)
  await finish(manager)
  return { paths: pkg[kind], reload: true }
}

function canToggleResource(item) {
  const meta = item.metadata
  if (!meta || meta.scope === 'temporary') return false
  if (meta.origin === 'package' && (!meta.packageRoot || item.path === meta.packageRoot)) return false
  return true
}

const MAX_SKILL_PREVIEW_BYTES = 32 * 1024

async function readSkillMeta(filePath) {
  if (!filePath) return {}
  try {
    const file = await lstat(filePath)
    if (!file.isFile()) return {}
    const raw = await readFile(filePath, 'utf8')
    const content = raw.length > MAX_SKILL_PREVIEW_BYTES ? raw.slice(0, MAX_SKILL_PREVIEW_BYTES) : raw
    let name
    let description
    const fm = /^---\r?\n([\s\S]*?)\r?\n---/.exec(raw.replace(/^\uFEFF/, ''))
    if (fm) {
      for (const line of fm[1].split(/\r?\n/)) {
        const match = /^(name|description):\s*(.*)$/.exec(line)
        if (!match) continue
        const val = match[2].trim().replace(/^["']|["']$/g, '')
        if (!val) continue
        if (match[1] === 'name') name = val
        else description = val
      }
    }
    return { name, description, content }
  } catch {
    return {}
  }
}

export async function resources(env, route, input) {
  const { pi, ctx, agentDir } = env
  const skills = () => commands(pi, 'skill')
  const templates = () => commands(pi, 'prompt')
  if (route === 'packages/manage' && input.action === 'reload') {
    await ctx.reload()
    return { reloaded: true }
  }
  const { DefaultPackageManager } = await env.sdk('core/package-manager')
  const manager = env.settings()
  const packages = new DefaultPackageManager({ cwd: ctx.cwd, agentDir, settingsManager: manager, commandOutput: 'capture', builtinExtensions: builtins })
  const resolve = () => packages.resolve(async () => 'skip')
  const installed = () => packages.listConfiguredPackages().filter(row => !isAccount(row.source))
  if (route === 'skills/list') {
    const live = skills()
    const liveByPath = new Map()
    for (const cmd of live) {
      if (cmd.path) liveByPath.set(cmd.path, cmd)
    }
    const { skills: resolvedSkills = [] } = await resolve()
    const seen = new Set()
    const rows = []
    for (const item of resolvedSkills) {
      if (isAccount(basename(item.path))) continue
      seen.add(item.path)
      const cmd = liveByPath.get(item.path)
      const meta = await readSkillMeta(item.path)
      const fallbackName = basename(item.path).toLowerCase() === 'skill.md'
        ? basename(dirname(item.path))
        : basename(item.path, extname(item.path))
      rows.push({
        id: item.path,
        name: cmd?.name || meta.name || fallbackName,
        description: cmd?.description || meta.description || '',
        path: item.path,
        scope: item.metadata?.scope || cmd?.scope || 'user',
        source: 'skill',
        enabled: item.enabled,
        canToggle: canToggleResource(item),
        ...(meta.content ? { content: meta.content } : {}),
      })
    }
    for (const cmd of live) {
      if (cmd.path && seen.has(cmd.path)) continue
      const meta = cmd.path ? await readSkillMeta(cmd.path) : {}
      rows.push({
        ...cmd,
        canToggle: false,
        ...(meta.content ? { content: meta.content } : {}),
      })
    }
    return rows
  }
  if (route === 'plugins/list') {
    const { extensions } = await resolve()
    return extensions.filter(item => !isAccount(basename(item.path))).map(item => ({
      id: item.path,
      name: basename(item.path),
      source: item.metadata.source,
      enabled: item.enabled,
      canToggle: canToggleResource(item),
      description: item.path,
    }))
  }
  if (route === 'packages/read') {
    switch (input.action) {
      case 'list': return installed()
      case 'inventory': {
        if (!Object.hasOwn(resourceTypes, input.kind)) throw new Error('资源类型无效')
        return (await resolve())[input.kind].filter(item => !isAccount(basename(item.path)))
      }
      case 'commands': return commands(pi, 'extension')
      case 'templates': return templates()
      case 'read': return sourceText(input.kind === 'skills' ? skills() : templates(), input)
      default: throw new Error('未知的资源查询')
    }
  }
  if (route !== 'packages/manage') throw new Error('未知的操作')
  const explicitLocal = typeof input.local === 'boolean' ? input.local : undefined
  if (explicitLocal === true && !ctx.isProjectTrusted()) throw new Error('此项目尚未获得 Pi 信任')
  if (input.action === 'create') return createResource(explicitLocal === true ? join(ctx.cwd, '.pi') : agentDir, input)
  if (input.action === 'paths' || input.action === 'toggle') {
    if (!Object.hasOwn(resourceTypes, input.kind)) throw new Error('资源类型无效')
    const key = input.kind
    let local = explicitLocal === true
    let paths
    if (input.action === 'paths') {
      const values = (local ? manager.getProjectSettings() : manager.getGlobalSettings())[key] ?? []
      paths = stringList(input.paths)
      void values
    } else {
      const list = (await resolve())[key]
      const targetPath = typeof input.path === 'string' ? input.path.trim() : ''
      let row
      if (targetPath) {
        row = list.find(item => item.path === targetPath)
      } else if (typeof input.name === 'string' && input.name.trim()) {
        const matches = list.filter(item => basename(item.path) === input.name.trim())
        if (matches.length === 1) row = matches[0]
      }
      if (!row || typeof input.enabled !== 'boolean' || isAccount(basename(row.path))) throw new Error('当前目录没有该资源')
      local = explicitLocal ?? (row.metadata.scope === 'project')
      if (local && !ctx.isProjectTrusted()) throw new Error('此项目尚未获得 Pi 信任')
      if (row.metadata.scope === 'project' && !local) throw new Error('请使用项目级设置管理项目资源')
      let result
      if (row.metadata.origin === 'package') {
        result = await togglePackage(env, manager, row, { ...input, local })
      } else {
        const values = (local ? manager.getProjectSettings() : manager.getGlobalSettings())[key] ?? []
        paths = withOverride(values, row.path, input.enabled)
        if (local && row.metadata.scope === 'user' && row.metadata.source !== 'builtin' && !paths.includes(row.path)) paths.unshift(row.path)
        manager['set' + (local ? 'Project' : '') + resourceTypes[key] + 'Paths'](paths)
        await finish(manager)
        result = { paths, reload: true }
      }
      if (input.reload === true) await ctx.reload()
      return { ...result, enabled: input.enabled, reloaded: input.reload === true }
    }
    manager['set' + (local ? 'Project' : '') + resourceTypes[key] + 'Paths'](paths)
    await finish(manager)
    return { paths, reload: true }
  }
  const local = explicitLocal === true
  let source = input.source?.trim()
  if (source && (source.startsWith('-') || source.includes('\0') || isAccount(source))) throw new Error('无效的安装源')
  if (source && (input.action === 'update' || input.action === 'remove')) {
    // Configured local paths are relative to the settings file. Pi resolves
    // arguments to update/remove from the session's working directory.
    const scope = local ? 'project' : 'user'
    const matches = installed().filter(row => input.action === 'update' || row.scope === scope).map(row => {
      const base = row.scope === 'project' ? join(ctx.cwd, '.pi') : agentDir
      const target = resolvePath(base, row.source) === row.installedPath ? row.installedPath : row.source
      return { source: row.source, target }
    }).filter(row => row.source === source || row.target === source)
    const targets = new Set(matches.map(row => row.target))
    if (targets.size > 1) throw new Error('多个本地包使用相同的相对路径，请填写完整安装路径')
    if (matches.length) source = matches[0].target
    else if (input.action === 'update') throw new Error('只能更新已配置的包')
  }
  if (input.action === 'install') await packages.installAndPersist(required(source, '安装来源'), { local })
  else if (input.action === 'remove') {
    if (!await packages.removeAndPersist(required(source, '安装来源'), { local })) throw new Error('在所选范围找不到该包')
  } else if (input.action === 'update') {
    if (!source && input.all !== true) throw new Error('请指定包或勾选全部更新')
    await packages.update(source || undefined)
  } else throw new Error('未知的包管理操作')
  await finish(manager)
  return { packages: installed(), reload: true }
}
