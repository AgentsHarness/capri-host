package rpc

import (
	"os/exec"
	"testing"
)

func TestHarnessAssistantStream(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("Node.js is required for the Cordis fixture")
	}
	const fixture = `
import assert from 'node:assert/strict'
import { watchAssistant } from './harness_stream.mjs'
const listeners = new Map()
const agents = new Map()
const ctx = { agents, on: (name, listener) => listeners.set(name, listener) }
const live = []
const project = watchAssistant(ctx, async frame => live.push(frame.params))
function source(id, origin) {
  const session = { id, header: { origin } }
  const agent = { id, session }
  agents.set(id, agent)
  const frame = data => listeners.get('agent/assistant-stream')({ agent, frame: { attemptId: id + ':1', ...data } })
  frame({ type: 'start', turn: 1, step: 1 })
  return {
    chunk(chunk, time) { frame({ type: 'chunk', chunk, time }) },
    commit(content) {
      listeners.get('session/event')(session, { type: 'assistant/message', data: {
        turn: 1, step: 1, message: { id: 'same', content },
      } })
      frame({ type: 'end', outcome: { eventType: 'assistant/message' } })
    },
    update(text, sessionUpdate = 'agent_message_chunk') {
      const update = { sessionUpdate, messageId: 'same', content: { type: 'text', text } }
      return project({ method: 'session/update', params: { sessionId: id, update } })
    },
  }
}
const main = source('main')
const other = source('other')
source('child','subagent').chunk({ type: 'text-delta', index: 0, text: 'hidden' })
main.chunk({ type: 'block-start', index: 0, blockType: 'reasoning' }, 20)
main.chunk({ type: 'reasoning-delta', index: 0, text: 'one' }, 21)
assert.deepEqual(live.map(row => row.update.content.text), ['one'])
main.chunk({ type: 'reasoning-delta', index: 0, text: ' two' }, 22)
const thought = { type: 'reasoning', text: 'one two' }
main.chunk({ type: 'block-end', index: 0, block: thought }, 25)
main.chunk({ type: 'text-delta', index: 1, text: 'hi' })
assert.deepEqual(live.map(row => row.update.content.text), ['one', ' two', '', 'hi'])
assert.deepEqual(live[2].capriThought, { index: 0, startMs: 20, endMs: 25 })
assert.equal(live[2].update.messageId, live[0].update.messageId)
const answer = { type: 'text', text: 'hi!' }
main.commit([thought, answer, answer])
other.commit([answer])
assert.equal(main.update('one two', 'agent_thought_chunk'), undefined)
assert.equal(other.update('hi!').params.update.content.text, 'hi!')
assert.equal(main.update('hi!').params.update.content.text, '!')
assert.equal(main.update('hi!').params.update.content.text, 'hi!')
`
	if output, err := exec.CommandContext(t.Context(), node, "--input-type=module", "-e", fixture).CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, output)
	}
}
