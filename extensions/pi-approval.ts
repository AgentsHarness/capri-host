import type { ExtensionAPI } from '@earendil-works/pi-coding-agent'

export default function capriApproval(pi: ExtensionAPI) {
  pi.on('session_start', (_event, context) => {
    context.ui.setStatus('capri-approval', 'ready')
  })

  pi.on('tool_call', async (event, context) => {
    if (!context.hasUI) return { block: true, reason: 'Capri 无法显示确认请求' }
    const input = event.input as Record<string, unknown>
    const detail = input.command ?? input.path ?? input.url ?? input.pattern ?? ''
    const summary = typeof detail === 'string' ? detail : ''
    const confirmed = await context.ui.confirm(
      `允许 Pi 调用 ${event.toolName}？`,
      [context.cwd, summary].filter(Boolean).join('\n'),
    )
    if (!confirmed) return { block: true, reason: '用户未批准本次工具调用' }
  })
}
