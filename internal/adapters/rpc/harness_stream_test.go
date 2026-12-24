package rpc

import (
	"encoding/json"
	"os/exec"
	"testing"
)

func TestHarnessMissingBlockStartAndLateSuffix(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("Node.js is required for the Cordis fixture")
	}
	const fixture = `
import assert from 'node:assert/strict'
import { watchAssistant } from './harness_stream.mjs'
const hooks = {}
const session = { id: 's', header: {} }
const agent = { id: 'a', session }
const ctx = { agents: new Map([['a', agent]]), on: (name, fn) => { hooks[name] = fn } }
const frames = []
const project = watchAssistant(ctx, frame => frames.push(frame.params))
const emit = frame => hooks['agent/assistant-stream']({ agent, frame: { attemptId: 'live', ...frame } })
const stream = JSON.parse(process.argv[1])
emit({ type: 'start', turn: 1, step: 1 })
stream.forEach(emit)
const expected = { index: 0, startMs: 100, endMs: 700 }
const thought = frames.filter(f => f.capriThought?.index === 0)
assert.deepEqual(thought.map(f => f.update.content.text), ['a', '', 'b'])
assert.deepEqual(thought[1].capriThought, expected)
assert.deepEqual(thought[2].capriThought, expected)
// A committed message without a live prefix goes through committedSpan.
const message = { id: 'saved', content: [{ type: 'reasoning', text: 'ab' }] }
hooks['session/event'](session, { type: 'assistant/message', data: { turn: 2, step: 1, stream, message } })
const update = { sessionUpdate: 'agent_thought_chunk', messageId: 'saved', content: { type: 'text', text: 'ab' } }
assert.deepEqual(project({ params: { sessionId: 's', update } }).params.capriThought, expected)
`
	for _, kind := range []string{"text-delta", "tool-call-delta", "reasoning-delta"} {
		stream := []any{
			object{"type": "chunk", "time": 100.0, "chunk": object{"type": "reasoning-delta", "index": 0.0, "text": "a"}},
			object{"type": "chunk", "time": 700.0, "chunk": object{"type": kind, "index": 1.0, "text": "next"}},
			object{"type": "chunk", "time": 1500.0, "chunk": object{"type": "block-end", "index": 0.0, "block": object{"type": "reasoning", "text": "ab"}}},
		}
		if span := dshThought("saved", 0, "ab", stream); span.StartMs != 100 || span.EndMs != 700 {
			t.Fatalf("%s archive span: %+v", kind, span)
		}
		data, err := json.Marshal(stream)
		if err != nil {
			t.Fatal(err)
		}
		if output, err := exec.CommandContext(t.Context(), node, "--input-type=module", "-e", fixture, string(data)).CombinedOutput(); err != nil {
			t.Fatalf("%s: %v: %s", kind, err, output)
		}
	}
}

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

func TestHarnessStreamSealsDeferredReasoningAndEmitsRateDelta(t *testing.T) {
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
const frames = []
watchAssistant(ctx, async frame => frames.push(frame))
const session = { id: 'main', header: {} }
const agent = { id: 'main', session }
agents.set('main', agent)
const emit = data => listeners.get('agent/assistant-stream')({ agent, frame: { attemptId: 'main:1', ...data } })
emit({ type: 'start', turn: 1, step: 1 })
emit({ type: 'chunk', time: 100, chunk: { type: 'block-start', index: 0, blockType: 'reasoning' } })
emit({ type: 'chunk', time: 110, chunk: { type: 'reasoning-delta', index: 0, text: 'thinking' } })
// OpenAI-compatible DSH streams start the next block before sending block-end for reasoning.
emit({ type: 'chunk', time: 700, chunk: { type: 'block-start', index: 1, blockType: 'tool-call' } })
emit({ type: 'chunk', time: 710, chunk: { type: 'tool-call-delta', index: 1, id: 'c1', name: 'write', argumentsDelta: '{"path":"a.go"}' } })
emit({ type: 'chunk', time: 820, chunk: { type: 'tool-call-delta', index: 1, id: 'c1', name: 'write', argumentsDelta: ',"content":"hello"}' } })
// Deferred block-end arrives much later and must not overwrite the 100..700 span.
emit({ type: 'chunk', time: 1500, chunk: { type: 'block-end', index: 0, block: { type: 'reasoning', text: 'thinking' } } })
emit({ type: 'chunk', time: 1501, chunk: { type: 'block-end', index: 1, block: { type: 'tool-call' } } })

const thoughts = frames.filter(f => f.method === 'session/update' && f.params.update.sessionUpdate === 'agent_thought_chunk')
assert.equal(thoughts.length, 2)
assert.deepEqual(thoughts[0].params.capriThought, { index: 0, startMs: 100, endMs: undefined })
assert.deepEqual(thoughts[0].params._meta, { streamStartMs: 100, agentTimestampMs: 110 })
assert.equal(thoughts[1].params.update.content.text, '')
assert.deepEqual(thoughts[1].params.capriThought, { index: 0, startMs: 100, endMs: 700 })

const deltas = frames.filter(f => f.method === '_capri/streamDelta')
assert.equal(deltas.length, 2)
assert.equal(deltas[0].params.streamStartMs, 100)
assert.equal(deltas[0].params.text, '{"path":"a.go"}')
assert.equal(deltas[1].params.text, ',"content":"hello"}')
`
	if output, err := exec.CommandContext(t.Context(), node, "--input-type=module", "-e", fixture).CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, output)
	}

	// Archive replay must apply the same next-block bound for deferred block-end.
	span := dshThought("msg", 0, "thinking", []any{
		object{"type": "chunk", "time": float64(100), "chunk": object{"type": "block-start", "index": float64(0), "blockType": "reasoning"}},
		object{"type": "chunk", "time": float64(700), "chunk": object{"type": "block-start", "index": float64(1), "blockType": "text"}},
		object{"type": "chunk", "time": float64(1500), "chunk": object{"type": "block-end", "index": float64(0), "block": object{"type": "reasoning", "text": "thinking"}}},
	})
	if span.StartMs != 100 || span.EndMs != 700 {
		t.Fatalf("dshThought deferred end = %+v, want 100..700", span)
	}
	live := dshSpan("msg", 0, 100, 0)
	if live.StartMs != 100 || live.EndMs != 0 {
		t.Fatalf("dshSpan live start = %+v, want StartMs=100 EndMs=0", live)
	}
}
