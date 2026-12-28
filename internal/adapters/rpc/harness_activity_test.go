package rpc

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// Keep the real Cordis adapter and the Go decoder on opposite ends of a pipe.
// The fixture exposes no global list, model-cursor read, or unrestricted
// cancellation operation. Both parents and an unowned job share one process.
const activityFixture = `
import { createInterface } from 'node:readline'
import assert from 'node:assert/strict'
import { activity, watchActivity } from './harness_activity.mjs'

const send = frame => process.stdout.write(JSON.stringify(frame) + '\n')
const listeners = new Map()
const subscribers = new Map()
const root = id => ({ id, session: { id, header: { id } } })
const a = root('native-a'), b = root('native-b')
const child = { id: 'child', session: { header: { id: 'child', origin: 'subagent', parentSession: a.id } } }
const agents = new Map([a,b,child].map(agent => [agent.id,agent]))
const job = { owner: a.id, id: 'job-a', label: 'build', kind: 'bash', status: 'running', output: { total: 55 } }
const foreign = { ...job, id: 'job-b', owner: b.id }
const shared = { ...job, id: 'shared', owner: undefined }
const shell = { ...job, id: 'foreground' }
const info = { runId: 'run-id', id: child.id, provider: 'spawn', parentSessionId: a.id, local: true }
const services = {
  jobs: {
    events: { subscribe({owner}, fn) {
      assert.ok(owner === a.id || owner === b.id)
      subscribers.set(owner, fn)
      return () => subscribers.delete(owner)
    } },
    list(owner) {
      assert.ok(owner === a.id || owner === b.id)
      return [job, foreign, shared, shell]
    },
    readAt(id, from, owner) {
      if (job.output.total > 256 * 1024) {
        assert.deepEqual([id,from,owner], [job.id,1,a.id])
        return { chunks: [{ text: '中' + 'x'.repeat(256 * 1024 - 2) }], lossy: false }
      }
      assert.deepEqual([id,from,owner], [job.id,0,a.id])
      return { chunks: [{ text: 'before' }, { gapBefore: true, text: '之后' }], lossy: false }
    },
    kill(id, owner, reason) {
      assert.deepEqual([id,owner,reason], [job.id,a.id,'clientUi'])
      if (job.status === 'killed') return 'already-finished'
      job.status = 'killed'
      subscribers.get(owner)({ type: 'settled', job })
      return 'requested'
    },
  },
  sessionProjections: {
    getProjections(session, keys) {
      assert.deepEqual(keys, ['subagentCatalog'])
      assert.ok(session === a.session || session === b.session)
      return { values: { subagentCatalog: session === a.session ? [{ id: child.id, mode: 'continuable', label: 'Reviewer' }] : [] } }
    },
  },
  subagents: {
    interrupt(id, authority) {
      assert.equal(id, child.id)
      assert.equal(authority.kind, 'ancestor')
      assert.equal(authority.agent, a)
    },
    async prompt(request, signal) {
      assert.equal(request.childSessionId, child.id)
      assert.ok(request.requestId && !signal.aborted)
      assert.deepEqual(request.content, [{ type: 'text', text: 'review' }, { type: 'image', mediaType: 'image/png', data: 'abc' }])
      return { messageId: request.delivery }
    },
  },
}
const ctx = { agents, on: (name, fn) => listeners.set(name, fn), get: name => services[name] }
watchActivity(ctx, send)
let corrupt = false
function setup() {
  for (const agent of [a,b,child]) listeners.get('agent/created')({agent})
  assert.equal(subscribers.size, 2)
  for (const item of [shared, foreign, job]) subscribers.get(a.id)({type: 'registered', job: item})
  listeners.get('subagent/start')({ ...info, parentSessionId: b.id })
  listeners.get('subagent/start')(info)
  listeners.get('subagent/end')({ ...info, id: 'wrong-child', stopReason: 'completed' })
}
async function dispatch(method, params) {
  if (method === 'fixture/setup') {
    setup()
    const event = listeners.get('session/event')
    event(a.session, { type: 'tool/call', data: { callId: 'cmd', arguments: '{}' } })
    event(a.session, { type: 'job/registered', data: { jobId: shell.id, toolCall: { callId: 'cmd' } } })
    subscribers.get(a.id)({ type: 'registered', job: shell })
    await assert.rejects(activity(ctx, a, '_capri/activity/taskList', { sessionId: b.id }))
    await assert.rejects(activity(ctx, child, '_capri/activity/taskList', { sessionId: child.id }))
    return {}
  }
  if (method === 'fixture/shell') {
    const event = listeners.get('session/event')
    const notify = subscribers.get(a.id)
    notify({ type: 'settled', job: { ...shell, status: 'completed' } })
    notify({ type: 'removed', job: shell })
    event(a.session, { type: 'tool/result', data: { message: { toolCallId: 'cmd' } } })
    for (const kind of ['promoted', 'background']) {
      shell.id = kind
      const args = JSON.stringify({ run_in_background: kind === 'background' })
      event(a.session, { type: 'tool/call', data: { callId: kind, arguments: args } })
      event(a.session, { type: 'job/registered', data: { jobId: kind, toolCall: { callId: kind } } })
      notify({ type: 'registered', job: shell })
      const list = () => activity(ctx, a, '_capri/activity/taskList', { sessionId: a.id })
      assert.equal((await list()).items.some(row => row.taskId === kind), kind === 'background')
      listeners.get('tools/result')({ agent: a, callId: kind }, { value: { kind, jobId: kind } })
      assert.ok((await list()).items.some(row => row.taskId === kind))
      for (let pass = 0; pass < 2; pass++) notify({type: 'settled', job: { ...shell, status: 'completed' }})
      notify({ type: 'removed', job: shell })
    }
    shell.owner = undefined
    return {}
  }
  if (method === 'fixture/end') {
    agents.delete(child.id)
    listeners.get('subagent/end')({ ...info, stopReason: 'aborted' })
    agents.set(child.id, child)
    listeners.get('subagent/start')({ ...info, runId: 'new-run' })
    return {}
  }
  if (method === 'fixture/large') { job.output.total = 256 * 1024 + 1; return {} }
  if (method === 'fixture/corrupt') { corrupt = true; return {} }
  if (method === 'fixture/dispose') {
    listeners.get('agent/disposed')({agent: a})
    assert.deepEqual([...subscribers.keys()], [b.id])
    return {}
  }
  const reply = await activity(ctx, agents.get(params.sessionId), method, params)
  if (corrupt) {
    if (reply.items) reply.items.push({ sessionId: b.id, taskId: 'wrong', running: true })
    else reply.sessionId = b.id
  }
  return reply
}
for await (const line of createInterface({ input: process.stdin })) {
  const { id, method, params } = JSON.parse(line)
  try { send({ id, result: await dispatch(method, params) }) }
  catch (error) { send({ id, error: { message: error.stack } }) }
}
`

func TestHarnessActivity(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("Node.js is required for the Cordis fixture")
	}
	cwd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	d := &Driver{Kind: "dsh", peers: map[string]*peer{}}
	client, err := stdio.Spawn(node, cwd, nil, []string{"--input-type=module", "-e", activityFixture}, d.receive)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	events := make(chan protocol.Event, 16)
	first := protocol.HistorySource{ID: "public-a", NativeID: "native-a", Cwd: "/a"}
	second := protocol.HistorySource{ID: "public-b", NativeID: "native-b", Cwd: "/b"}
	d.mu.Lock()
	d.client = client
	for _, src := range []protocol.HistorySource{first, second} {
		d.peers[src.NativeID] = &peer{driver: d, client: client, id: src.NativeID, publicID: src.ID, cwd: src.Cwd,
			sink: protocol.Sink{Emit: func(event protocol.Event) { events <- event }}}
	}
	d.mu.Unlock()
	fixture := func(action string) {
		t.Helper()
		if _, err := call(client, ctx, "fixture/"+action, object{}); err != nil {
			t.Fatal(err)
		}
	}
	next := func(want protocol.Kind) protocol.Event {
		t.Helper()
		select {
		case e := <-events:
			if e.Type != want {
				t.Fatalf("received %+v, want %s", e, want)
			}
			return e
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		return protocol.Event{}
	}
	fixture("setup")
	running := next(protocol.TaskBackgrounded).Task
	if running == nil || running.SessionID != first.ID || running.TaskID != "job-a" || !running.Running {
		t.Fatal("unowned or foreign task notification", running)
	}
	spawned := next(protocol.SubagentSpawned).Subagent
	if spawned == nil || spawned.ParentSessionID != first.ID || spawned.SubagentID != "run-id" || spawned.ChildSessionID != "" || spawned.StartedAtEpochMs == 0 {
		t.Fatal("incorrect subagent identity", spawned)
	}
	for _, src := range []protocol.HistorySource{{ID: first.ID, NativeID: second.NativeID, Cwd: second.Cwd}, {ID: first.ID, NativeID: first.NativeID, Cwd: second.Cwd}, {ID: first.ID, Cwd: first.Cwd}} {
		if _, err := d.ActivityTasks(ctx, src); !errors.Is(err, protocol.ErrNotFound) {
			t.Fatalf("accepted mismatched source %+v: %v", src, err)
		}
	}
	for src, wantID := range map[protocol.HistorySource]string{first: "job-a", second: "job-b"} {
		rows, err := d.ActivityTasks(ctx, src)
		if err != nil || rows.Partial || len(rows.Items) != 1 || rows.Items[0].SessionID != src.ID || rows.Items[0].TaskID != wantID {
			t.Fatal("task registry", rows, err)
		}
	}
	for _, id := range []string{"shared", "job-b", "foreground"} {
		if _, err := d.ActivityLog(ctx, first, id); !errors.Is(err, protocol.ErrNotFound) {
			t.Fatal(id, err)
		}
		if reply, err := d.KillActivityTask(ctx, first, id, capri.TaskKillClientUI); err != nil || reply.Outcome != capri.TaskNotFound {
			t.Fatal(id, reply, err)
		}
	}
	fixture("shell")
	for _, id := range []string{"promoted", "background"} {
		if next(protocol.TaskBackgrounded).Task.TaskID != id || next(protocol.TaskCompleted).Task.TaskID != id {
			t.Fatal("unbalanced background lifecycle", id)
		}
	}
	for range 2 {
		log, err := d.ActivityLog(ctx, first, "job-a")
		if err != nil || log.Output != "before之后" || !log.Truncated || !log.Running || log.Completed || log.Command != "build" {
			t.Fatal(log, err)
		}
	}
	for _, outcome := range []string{capri.TaskKilled, capri.TaskAlreadyExited} {
		reply, err := d.KillActivityTask(ctx, first, "job-a", capri.TaskKillClientUI)
		if err != nil || reply.Outcome != outcome {
			t.Fatal(reply, err)
		}
	}
	settled := next(protocol.TaskCompleted).Task
	if settled == nil || settled.Running || !settled.Failed || settled.SessionID != first.ID {
		t.Fatal(settled)
	}
	agents, err := d.ActivitySubagents(ctx, first)
	if err != nil || agents.Partial || len(agents.Items) != 1 || agents.Items[0].Description != "Reviewer" || agents.Items[0].ParentSessionID != first.ID {
		t.Fatal(agents, err)
	}
	msg := capri.SubagentMessagePayload{AgentAddress: "run-id", Content: []any{object{"type": "text", "text": "review"}, object{"type": "image", "mimeType": "image/png", "data": "abc"}}}
	if _, err := d.MessageActivitySubagent(ctx, second, msg); !errors.Is(err, protocol.ErrNotFound) {
		t.Fatal("foreign message allowed", err)
	}
	if _, err := d.CancelActivitySubagent(ctx, second, "run-id"); !errors.Is(err, protocol.ErrNotFound) {
		t.Fatal("foreign interrupt allowed", err)
	}
	if _, err := d.CancelActivitySubagent(ctx, first, "child"); !errors.Is(err, protocol.ErrNotFound) {
		t.Fatal("child ID acted as run ID", err)
	}
	for _, delivery := range []string{"steer", "queue"} {
		msg.Queue = delivery == "queue"
		receipt, err := d.MessageActivitySubagent(ctx, first, msg)
		if err != nil || receipt["messageId"] != delivery {
			t.Fatal(receipt, err)
		}
	}
	if receipt, err := d.CancelActivitySubagent(ctx, first, "run-id"); err != nil || receipt["accepted"] != true {
		t.Fatal(receipt, err)
	}
	fixture("end")
	finished := next(protocol.SubagentFinished)
	if finished.SubagentStatus != "cancelled" || finished.Subagent.DurationMs == nil {
		t.Fatal(finished)
	}
	if next(protocol.SubagentSpawned).Subagent.SubagentID != "new-run" {
		t.Fatal("resumed run must have a new operation ID")
	}
	if _, err := d.MessageActivitySubagent(ctx, first, msg); !errors.Is(err, protocol.ErrNotFound) {
		t.Fatal("stale run addressed a new activation", err)
	}
	fixture("large")
	log, err := d.ActivityLog(ctx, first, "job-a")
	if err != nil || !log.Truncated || !log.Completed || !log.Failed || len(log.Output) != 256*1024-2 || log.Output[0] != 'x' {
		t.Fatal("log tail split a UTF-8 sequence or lost terminal state", err)
	}
	fixture("corrupt")
	partial, err := d.ActivityTasks(ctx, first)
	if err != nil || !partial.Partial || len(partial.Items) != 1 {
		t.Fatal("bad rows must not prove absence", partial, err)
	}
	if _, err := d.ActivityLog(ctx, first, "job-a"); !errors.Is(err, protocol.ErrConflict) {
		t.Fatal("foreign reply accepted", err)
	}
	fixture("dispose")
	if len(events) != 0 {
		t.Fatal("unrelated notifications escaped the native scope")
	}
}

func TestHarnessActivityWithoutAttachment(t *testing.T) {
	driver := &Driver{Kind: "dsh"}
	if _, err := driver.ActivitySubagents(t.Context(), protocol.HistorySource{ID: "not-open", NativeID: "native"}); !errors.Is(err, protocol.ErrNotFound) || driver.client != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := driver.ActivityTasks(ctx, protocol.HistorySource{}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	codex := &Driver{Kind: "codex"}
	if _, err := codex.ActivityTasks(t.Context(), protocol.HistorySource{}); !errors.Is(err, protocol.ErrUnsupported) {
		t.Fatal(err)
	}
}

func TestReportsHistoricalTasksByRuntime(t *testing.T) {
	for kind, want := range map[string]bool{"codex": false, "agy": true, "dsh": false} {
		d := &Driver{Kind: kind}
		if got := d.ReportsHistoricalTasks(); got != want {
			t.Fatalf("%s ReportsHistoricalTasks = %v, want %v", kind, got, want)
		}
	}
}
