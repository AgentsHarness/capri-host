package server

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/acp"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func TestClientResponsePermissionIdentityAndSingleClaim(t *testing.T) {
	for _, test := range []struct {
		name, result, native string
	}{
		{"once", `{"outcome":"accepted","optionId":"allow-once"}`, `{"outcome":{"outcome":"selected","optionId":"allow-once"}}`},
		{"command", `{"outcome":"accepted","optionId":"allow-always-command","scope":{"commandParts":["gh","api"],"isGlob":false}}`, `{"outcome":{"outcome":"selected","optionId":"allow-always-command"},"_meta":{"command_parts":["gh","api"],"is_glob":false}}`},
		{"followup", `{"outcome":"cancelled","followupMessage":"revise"}`, `{"outcome":{"outcome":"selected","optionId":"reject-once"},"_meta":{"followup_message":"revise"}}`},
		{"cancel", `{"outcome":"cancelled"}`, `{"outcome":{"outcome":"cancelled"}}`},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Setenv(ACPHostFakeAgentEmitPermission, "1")
			path := filepath.Join(t.TempDir(), "responses.jsonl")
			t.Setenv(ACPHostFakeAgentRecord, path)
			s, b, dir := nativeHistoryServer(t)
			sid := createActiveSessionIn(t, s, dir, "grok")
			other := createActiveSessionIn(t, s, dir, "example")
			id := waitPendingPermission(t, b)
			stamp := b.Snapshot().PendingRequests[0].ReceivedAt
			post := func(session, kind string, received int64, result string, want int) {
				t.Helper()
				body := fmt.Sprintf(`{"sessionId":%q,"requestId":%q,"receivedAt":%d,"interactionKind":%q,"result":%s}`, session, id, received, kind, result)
				if rec := postJSON(t, s, capri.RespondPath, body); rec.Code != want {
					t.Fatalf("%s: got %d %s, want %d", body, rec.Code, rec.Body, want)
				}
			}
			for _, fields := range []string{``, `,"result":{},"error":"failed"`, `,"result":null`} {
				invalid := fmt.Sprintf(`{"sessionId":%q,"requestId":%q,"receivedAt":%d,"interactionKind":"permission"%s}`, sid, id, stamp, fields)
				if rec := postJSON(t, s, capri.RespondPath, invalid); rec.Code != 400 {
					t.Fatalf("invalid result/error: %s returned %d", invalid, rec.Code)
				}
			}
			post("", "permission", stamp, test.result, 400)
			post(sid, "", stamp, test.result, 400)
			post(sid, "permission", 0, test.result, 400)
			post(other, "permission", stamp, test.result, 404)
			post(sid, "permission", stamp+1, test.result, 404)
			post(sid, "question", stamp, test.result, 400)
			mixed := fmt.Sprintf(`{"sessionId":%q,"requestId":%q,"receivedAt":%d,"interactionKind":"permission","cancelled":true,"result":%s}`, sid, id, stamp, test.result)
			if rec := postJSON(t, s, capri.RespondPath, mixed); rec.Code != 400 {
				t.Fatalf("unexpected top-level cancellation accepted: %d", rec.Code)
			}
			post(sid, "permission", stamp, `{"outcome":"accepted","optionId":"allow-once","scope":{"unknown":true}}`, 400)
			post(sid, "permission", stamp, `{"outcome":"accepted","optionId":"allow-once","cancelled":true}`, 400)
			post(sid, "permission", stamp, test.result, 200)
			post(sid, "permission", stamp, test.result, 404)
			lines := readRecordedResponses(t, path)
			var want map[string]any
			if err := json.Unmarshal([]byte(test.native), &want); err != nil || len(lines) != 1 || !reflect.DeepEqual(lines[0]["result"], want) {
				t.Fatalf("got %v, want %s", lines, test.native)
			}
		})
	}
}

// waitPendingPermission polls the bridge until the fake agent's
// session/request_permission request shows up and returns its requestId.
func waitPendingPermission(t *testing.T, b *acp.Bridge) string {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for _, p := range b.Snapshot().PendingRequests {
			if p.Method == "session/request_permission" {
				return p.RequestID
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("fake agent's permission request never became pending")
	return ""
}

// readRecordedResponses polls the fake agent's record file until the host's
// permission response arrives and returns every recorded line.
func readRecordedResponses(t *testing.T, path string) []map[string]any {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		data, err := os.ReadFile(path)
		if err == nil && strings.TrimSpace(string(data)) != "" {
			var out []map[string]any
			for _, ln := range strings.Split(strings.TrimSpace(string(data)), "\n") {
				var m map[string]any
				if json.Unmarshal([]byte(ln), &m) == nil {
					out = append(out, m)
				}
			}
			return out
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("fake agent never recorded a permission response in %s", path)
	return nil
}
