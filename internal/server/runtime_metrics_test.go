package server

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/adapters/pi"
	"github.com/AgentsHarness/capri-host/internal/config"
	"github.com/AgentsHarness/capri-host/internal/runtime"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func TestCapriPiSessionReads(t *testing.T) {
	dir := t.TempDir()
	// The old branch still counts towards billed usage, but not the window.
	history := `{"type":"session","id":"native","cwd":` + quotedPath(t, dir) + `}
{"type":"message","id":"u","message":{"role":"user","content":"hi"}}
{"type":"message","id":"old","parentId":"u","message":{"role":"assistant","model":"old","timestamp":10000,"usage":{"input":300,"output":5,"cost":{"total":0.1}}}}
{"type":"compaction","id":"c","parentId":"u","timestamp":"1970-01-01T00:00:20Z","usage":{"input":8,"output":2,"cost":{"total":0.05}}}
{"type":"message","id":"m","parentId":"c","message":{"role":"assistant","model":"new","provider":"demo","api":"test-api","thinkingLevel":"high","timestamp":30000,"content":[{"type":"toolCall","name":"read"}],"durationMs":2000,"usage":{"input":5,"output":30,"reasoning":4,"cacheRead":75,"cacheWrite":20,"cost":{"total":0.25}}}}
{"type":"message","id":"r","parentId":"m","message":{"role":"toolResult","durationMs":95,"timestamp":31000,"usage":{"input":4,"output":1,"cost":{"total":0.02}}}}
`
	if err := os.WriteFile(filepath.Join(dir, "pi.jsonl"), []byte(history), 0600); err != nil {
		t.Fatal(err)
	}
	cfg := runtime.Config{HostID: "home", Dir: dir, Preferred: "pi"}
	// A nonexistent executable makes an accidental agent launch fail the test.
	manager := runtime.New(cfg, pi.Driver{Bin: filepath.Join(dir, "no-pi"), SessionsDir: dir})
	t.Cleanup(manager.Shutdown)
	s := New(config.Config{}, manager)
	rows, _, _, err := manager.ListSessions(t.Context())
	if err != nil || len(rows) != 1 {
		t.Fatal(rows, err)
	}
	id := rows[0].(map[string]any)["sessionId"].(string)
	read := func(path, key string, from, to int) map[string]any {
		t.Helper()
		body, _ := json.Marshal(map[string]any{"cwd": dir, "sessionId": id, "from": from, "to": to})
		rec := postJSON(t, s, path, string(body))
		result, _ := decodeBody(t, rec)[key].(map[string]any)
		if rec.Code != 200 || result == nil {
			t.Fatalf("%s %d %s", path, rec.Code, rec.Body)
		}
		return result
	}
	stats := read(capri.StatsPath, "stats", 0, 0)
	if stats["turns"] != 1.0 || stats["steps"] != 1.0 || stats["inputTokens"] != 412.0 || stats["outputTokens"] != 38.0 || stats["totalTokens"] != 450.0 || stats["tokensPerSec"] != 15.0 || stats["toolDurationMs"] != 95.0 {
		t.Fatal(stats)
	}
	info := read(capri.DetailsPath, "result", 0, 0)
	window := info["context"].(map[string]any)
	if info["model"] != "demo/new" || info["reasoningEffort"] != "high" || info["apiBackend"] != "test-api" || window["used"] != 130.0 || window["compactionCount"] != 1.0 {
		t.Fatal(info)
	}
	usage := read(capri.UsagePath, "result", 0, 0)
	if usage["costUsdTicks"] != 4200000000.0 || usage["cacheCreationTokens"] != 20.0 || usage["reasoningTokens"] != 4.0 || usage["modelCalls"] != 2.0 || usage["costEstimated"] != true {
		t.Fatal(usage)
	}
	report := read(capri.ReportPath, "result", 25, 30)
	if report["sessions"] != 1.0 || report["total"].(map[string]any)["totalTokens"] != 130.0 || report["byModel"].(map[string]any)["demo/new"] == nil {
		t.Fatal(report)
	}
	thin := read(capri.InfoPath, "session", 0, 0)
	if thin["hostId"] != "home" || thin["contextUsed"] != 130.0 || len(manager.Snapshot().Roster) != 0 {
		t.Fatal(thin)
	}
}

func quotedPath(t *testing.T, path string) string {
	t.Helper()
	data, err := json.Marshal(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}
