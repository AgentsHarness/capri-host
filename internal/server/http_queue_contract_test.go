package server

import (
	"fmt"
	"net/http/httptest"
	"reflect"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/config"
	"github.com/AgentsHarness/capri-host/internal/runtime"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func TestQueueCatalogAndConcurrentEdits(t *testing.T) {
	dir := t.TempDir()
	driver := &branchDriver{caps: map[string]bool{capri.ClientResponseCap: true, capri.Permissions: true, capri.FollowUp: true, capri.HostQueue: true, capri.QueueEdit: true, capri.QueueRemove: false}}
	host := runtime.New(runtime.Config{Dir: dir}, driver)
	defer host.Shutdown()
	s := New(config.Config{}, host)
	id := createActiveSessionIn(t, s, dir, "branches")
	hello := readSSEHello(t, s)
	for _, path := range []string{capri.StatusPath, capri.RuntimesPath} {
		rec := httptest.NewRecorder()
		s.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "http://127.0.0.1"+path, nil))
		if !reflect.DeepEqual(decodeBody(t, rec)["runtimes"], hello["runtimes"]) {
			t.Fatal(path)
		}
	}
	info := host.Snapshot().Runtimes[0]
	if !info.Capabilities[capri.QueueEdit] || !info.Capabilities[capri.HostQueue] || info.Capabilities[capri.QueueRemove] || info.Capabilities[capri.Steer] || info.CapabilityVersion != capri.CapabilityVersion {
		t.Fatal(info)
	}
	for _, pid := range []string{"active", "queued"} {
		_, _, err := host.PromptWithOpts(t.Context(), id, []capri.ContentBlock{{"type": "text", "text": "same"}, {"type": "image", "data": "AAA", "mimeType": "image/png"}}, capri.PromptOpts{MessageID: pid})
		if err != nil {
			t.Fatal(err)
		}
	}
	edit := func(scope, key, text string) int {
		body := fmt.Sprintf(`{"sessionId":%q,"id":"queued","newText":%q,"expectedVersion":1}`, id, text)
		rec := httptest.NewRecorder()
		s.Handler().ServeHTTP(rec, idemRequest("POST", "http://127.0.0.1/api/queue/edit", body, key, scope))
		return rec.Code
	}
	results := make(chan int, 2)
	for _, scope := range []string{"root", "direct"} {
		go func() { results <- edit(scope, "save-once", "winner") }()
	}
	if a, b := <-results, <-results; a != 200 || b != 200 {
		t.Fatal(a, b)
	}
	if got := edit("direct", "second-tab", "stale"); got != 409 {
		t.Fatal(got)
	}
	for _, op := range []string{"remove", "hold-edit", "release-edit", "interject", "clear"} {
		if rec := postJSON(t, s, "/api/queue/"+op, fmt.Sprintf(`{"sessionId":%q,"id":"queued"}`, id)); rec.Code != 422 {
			t.Fatal(op, rec.Code)
		}
	}
	snap := decodeBody(t, postJSON(t, s, "/api/queue/status", fmt.Sprintf(`{"sessionId":%q}`, id)))["queue"].(map[string]any)
	row := snap["entries"].([]any)[0].(map[string]any)
	if row["id"] != "queued" || row["version"] != 2.0 || row["imageCount"] != 1.0 || row["text"] != "winner" {
		t.Fatal(snap)
	}
}
