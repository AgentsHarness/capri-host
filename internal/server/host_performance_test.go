package server

import (
	"encoding/json"
	"net/http"
	"os"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/adapters/grok"
	"github.com/AgentsHarness/capri-host/internal/config"
	"github.com/AgentsHarness/capri-host/internal/runtime"
)

func TestHostPerformance(t *testing.T) {
	const path = "/api/host/performance"
	_, bridge := newFakeAgentServer(t)
	host := runtime.New(runtime.Config{HostID: "h", Dir: t.TempDir()}, &grok.Driver{Bridge: bridge})
	s := New(config.Config{HostID: "h", AccessToken: "secret"}, host)
	if rec := getJSON(t, s, path); rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated read: %d", rec.Code)
	}
	read := func() hostPerformance {
		t.Helper()
		rec := request(t, s, "GET", path, "Bearer secret", "")
		var result hostPerformance
		if rec.Code != 200 || json.Unmarshal(rec.Body.Bytes(), &result) != nil {
			t.Fatalf("status %d: %s", rec.Code, rec.Body)
		}
		return result
	}
	idle := read()
	if idle.HostID != "h" || idle.MemoryTotal == 0 || idle.MemoryUsed > idle.MemoryTotal || idle.CPUPercent == nil || *idle.CPUPercent < 0 || *idle.CPUPercent > 100 {
		t.Fatalf("invalid system metrics: %+v", idle)
	}
	if idle.Capri.PID != os.Getpid() || idle.Capri.CPUPercent == nil || idle.Capri.RSS == nil || *idle.Capri.RSS == 0 || idle.Agents == nil || len(idle.Agents) != 0 {
		t.Fatalf("idle host: %+v", idle)
	}
	if err := bridge.Boot(t.Context()); err != nil {
		t.Fatal(err)
	}
	active := read()
	if len(active.Agents) != 1 {
		t.Fatalf("booted Grok with no sessions: %+v", active)
	}
	agent := active.Agents[0]
	if agent.PID <= 0 || agent.PID == active.Capri.PID || agent.Name != "Grok Build" || agent.CPUPercent == nil || agent.RSS == nil || *agent.RSS == 0 {
		t.Fatalf("agent: %+v", agent)
	}
}
