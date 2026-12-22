package runtime

import (
	"maps"
	"testing"
)

type processPeer struct {
	*testPeer
	pid int
}

func (p processPeer) AgentPID() int { return p.pid }

func TestAgentProcesses(t *testing.T) {
	host := newTestManager(t.TempDir(), &testDriver{kind: "pi"}, &testDriver{kind: "codex"})
	add := func(id, kind string, pid int) {
		current := host.newSession(Record{ID: id, Runtime: kind})
		current.peer = processPeer{&testPeer{done: make(chan struct{})}, pid}
		host.sessions[id] = current
		host.residents.Store(current, id)
	}
	add("a", "codex", 42)
	add("b", "codex", 42)
	add("c", "pi", 43)
	add("d", "pi", 44)
	add("exited", "pi", 0)
	want := map[int]string{42: "codex", 43: "pi", 44: "pi"}
	if got := host.AgentProcesses(); !maps.Equal(got, want) {
		t.Fatal(got)
	}
	host.sessions["a"].stop()
	host.sessions["c"].stop()
	delete(want, 43)
	if got := host.AgentProcesses(); !maps.Equal(got, want) {
		t.Fatal(got)
	}
}
