package rpc_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// Opening the second parent starts work under the already attached first
// parent. Only the model stream is stubbed. DSH owns the two registries,
// activation identity, inbox, cancellation, log ring and lifecycle events.
const activityPlugin = `
export const name = 'activity-fixture'
export const inject = ['jobs', 'subagents', 'agents', 'llm']
export function apply(ctx) {
  let parent
  const reviewerReady = Promise.withResolvers()
  const writerGate = Promise.withResolvers()
  let first = true
  ctx.on('llm/stream', async function* ({ signal }) {
    if (first) {
      first = false
      reviewerReady.resolve()
      if (!signal.aborted) await new Promise(resolve => signal.addEventListener('abort', resolve, { once: true }))
      signal.throwIfAborted()
    }
    await writerGate.promise
    yield { type: 'block-start', index: 0, blockType: 'text' }
    yield { type: 'block-end', index: 0, block: { type: 'text', text: 'Done' } }
    yield { type: 'finish', reason: { kind: 'stop' } }
  })
  ctx.on('agent/created', async ({ agent }) => {
    if (agent.session.header.origin === 'subagent') return
    if (!parent) { parent = agent; return }
    ctx.jobs.start({ owner: parent.id, kind: 'bash', label: 'fixture-build', run(job) {
      const done = Promise.withResolvers()
      job.append('owned-output')
      return { cancel() { writerGate.resolve(); done.resolve({ status: 'killed' }) }, done: done.promise }
    } })
    const spawn = label => ctx.subagents.startActivation({
      provider: 'spawn', parent, label, delivery: 'caller',
      prompt: [{ type: 'text', text: label }], signal: new AbortController().signal,
    })
    // DSH preserves queued inputs across interrupt. Exercise delivery and
    // cancellation on separate children so neither can race the other.
    await spawn('Reviewer')
    await reviewerReady.promise
    await spawn('Writer')
  })
}
`

func TestNativeHarnessActivity(t *testing.T) {
	driver, dir := nativeRPCDriver(t, "dsh")
	if err := os.WriteFile(filepath.Join(dir, "activity-fixture.mjs"), []byte(activityPlugin), 0600); err != nil {
		t.Fatal(err)
	}
	profile := filepath.Join(dir, "cordis.patch.yml")
	data, err := os.ReadFile(profile)
	if err != nil {
		t.Fatal(err)
	}
	data = append(data, []byte("- insert:\n    - id: activity-fixture\n      name: ./activity-fixture.mjs\n")...)
	if err := os.WriteFile(profile, data, 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	events := make(chan protocol.Event, 16)
	open := func(id string) protocol.HistorySource {
		t.Helper()
		source := protocol.HistorySource{ID: id, Cwd: t.TempDir()}
		connection, opened, err := driver.Open(ctx, protocol.OpenOptions{ID: id, Cwd: source.Cwd}, protocol.Sink{Emit: func(e protocol.Event) {
			switch e.Type {
			case protocol.TaskBackgrounded, protocol.TaskCompleted, protocol.SubagentSpawned, protocol.SubagentFinished:
				events <- e
			}
		}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(connection.Close)
		source.NativeID = opened.NativeID
		return source
	}
	first, second := open("first"), open("second")
	tasks, err := driver.ActivityTasks(ctx, first)
	if err != nil || tasks.Partial || len(tasks.Items) != 1 || !tasks.Items[0].Running || tasks.Items[0].SessionID != first.ID {
		t.Fatal(tasks, err)
	}
	job := tasks.Items[0].TaskID
	others, err := driver.ActivityTasks(ctx, second)
	if err != nil || len(others.Items) != 0 {
		t.Fatal("other session sees native jobs", others, err)
	}
	if _, err := driver.ActivityLog(ctx, second, job); !errors.Is(err, protocol.ErrNotFound) {
		t.Fatal("other session read native job", err)
	}
	if result, err := driver.KillActivityTask(ctx, second, job, capri.TaskKillClientUI); err != nil || result.Outcome != capri.TaskNotFound {
		t.Fatal("other session stopped native job", result, err)
	}
	for range 2 {
		log, err := driver.ActivityLog(ctx, first, job)
		if err != nil || log.Output != "owned-output" || !log.Running {
			t.Fatal(log, err)
		}
	}
	agents, err := driver.ActivitySubagents(ctx, first)
	if err != nil || agents.Partial || len(agents.Items) != 2 || agents.Items[0].Description != "Reviewer" || agents.Items[1].Description != "Writer" {
		t.Fatal(agents, err)
	}
	run, writer := agents.Items[0].SubagentID, agents.Items[1].SubagentID
	msg := capri.SubagentMessagePayload{AgentAddress: writer, Queue: true, Content: []any{map[string]any{"type": "text", "text": "additional input"}}}
	if _, err := driver.MessageActivitySubagent(ctx, second, msg); !errors.Is(err, protocol.ErrNotFound) {
		t.Fatal("other session addressed child", err)
	}
	if _, err := driver.CancelActivitySubagent(ctx, second, run); !errors.Is(err, protocol.ErrNotFound) {
		t.Fatal("other session stopped child", err)
	}
	if receipt, err := driver.MessageActivitySubagent(ctx, first, msg); err != nil || receipt["messageId"] == nil {
		t.Fatal(receipt, err)
	}
	if result, err := driver.KillActivityTask(ctx, first, job, capri.TaskKillClientUI); err != nil || result.Outcome != capri.TaskKilled {
		t.Fatal(result, err)
	}
	if receipt, err := driver.CancelActivitySubagent(ctx, first, run); err != nil || receipt["accepted"] != true {
		t.Fatal(receipt, err)
	}
	seen := map[protocol.Kind]int{}
	for range 6 {
		select {
		case event := <-events:
			if task := event.Task; task != nil && (task.TaskID != job || task.SessionID != first.ID) {
				t.Fatal("wrong task owner", task)
			}
			if child := event.Subagent; child != nil {
				if child.ParentSessionID != first.ID || child.SubagentID != run && child.SubagentID != writer {
					t.Fatal("wrong child owner", child)
				}
				if event.Type == protocol.SubagentFinished && child.SubagentID == run && event.SubagentStatus != "cancelled" {
					t.Fatal("unexpected interrupt result", event.SubagentStatus)
				}
				if event.Type == protocol.SubagentFinished && child.SubagentID == writer && event.Text != "Done" {
					t.Fatal("missing child result", event.Text)
				}
			}
			seen[event.Type]++
		case <-ctx.Done():
			t.Fatal("incomplete native lifecycle", seen, ctx.Err())
		}
	}
	if seen[protocol.TaskBackgrounded] != 1 || seen[protocol.TaskCompleted] != 1 || seen[protocol.SubagentSpawned] != 2 || seen[protocol.SubagentFinished] != 2 {
		t.Fatal("unbalanced native lifecycle", seen)
	}
	remaining, err := driver.ActivitySubagents(ctx, first)
	if err != nil || len(remaining.Items) != 0 {
		t.Fatal(remaining, err)
	}
}
