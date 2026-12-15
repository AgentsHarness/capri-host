import { randomUUID } from 'node:crypto'
import { createRequire } from 'node:module'

// Only the question owner can settle a request. ACP continues to handle all
// other requests and replies, including its own permission decisions.
export function registerQuestions(ctx, send) {
  const require = createRequire(ctx.profileContext.installAnchor)
  const { UserQuestionError } = require('@deepseek-ai/dsh-user-questions')
  const pending = new Map()
  const shutdown = new AbortController()
  ctx.effect(() => () => shutdown.abort(), 'capri: user questions')

  ctx.on('user-questions/request', async (request, next) => {
    const { agent, questions } = request
    if (!agent || ctx.agents.get(agent.id) !== agent || agent.session.header.origin === 'subagent') return next()
    if (questions.some(q => q.intent?.kind === 'approval')) return next()
    const sessionId = String(agent.session.id)
    const signal = request.signal ? AbortSignal.any([request.signal, shutdown.signal]) : shutdown.signal
    const aborted = () => new UserQuestionError('Question no longer active', 'ASK_ABORTED')
    if (signal.aborted) throw aborted()
    const id = 'capri-question-' + randomUUID()
    const waiter = Promise.withResolvers()
    const cancel = () => {
      if (!pending.delete(id)) return
      waiter.reject(aborted())
      void send({ method: '_capri/questions/cancelled', params: { sessionId, requestId: id } })
        .catch(error => ctx.logger.warn('Could not withdraw question: ' + error.message))
    }
    pending.set(id, waiter)
    signal.addEventListener('abort', cancel, { once: true })
    try {
      void send({ method: '_capri/questions', id, params: { sessionId, questions } }).catch(waiter.reject)
      const result = await waiter.promise
      if (signal.aborted) throw aborted()
      if (result?.cancelled === true && Object.keys(result).length === 1) {
        throw new UserQuestionError('The user dismissed the question', 'ASK_CANCELLED')
      }
      if (!validAnswers(result, questions)) throw new UserQuestionError('Invalid question answers', 'BAD_ANSWER')
      return result
    } catch (error) {
      if (error instanceof UserQuestionError) throw error
      throw new UserQuestionError('Could not deliver the question', 'PROVIDER_ERROR', { cause: error })
    } finally {
      pending.delete(id)
      signal.removeEventListener('abort', cancel)
    }
  })

  return frame => {
    if (frame.method !== undefined) return false
    const waiter = pending.get(frame.id)
    if (!waiter) return false
    pending.delete(frame.id)
    if (frame.error) waiter.reject(new UserQuestionError('Question request failed', 'PROVIDER_ERROR'))
    else waiter.resolve(frame.result)
    return true
  }
}

// DSH's plan review checks an exact offered label. Free text must remain a
// separate custom answer, even if the user typed that same label.
function validAnswers(result, questions) {
  if (!Array.isArray(result?.answers) || result.answers.length !== questions.length || Object.keys(result).length !== 1) return false
  const byId = new Map(questions.map(q => [q.id, q]))
  for (const answer of result.answers) {
    const question = byId.get(answer?.id)
    if (!question || !Array.isArray(answer.selected)) return false
    byId.delete(answer.id)
    const custom = Object.hasOwn(answer, 'custom')
    if (Object.keys(answer).length !== (custom ? 3 : 2)) return false
    if (custom && (typeof answer.custom !== 'string' || !answer.custom.trim())) return false
    const count = answer.selected.length + Number(custom)
    if (!count || (!question.multiSelect && count !== 1)) return false
    const labels = new Set(question.options?.map(option => option.label))
    if (!answer.selected.every(label => typeof label === 'string' && labels.delete(label))) return false
  }
  return byId.size === 0
}
