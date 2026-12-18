package rpc_test

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// Run the actual owner plugin and tunnel worker against an isolated Relay.
// No public link or real credentials are needed, even with an existing profile.
func TestNativeHarnessShare(t *testing.T) {
	driver, dir := nativeRPCDriver(t, "dsh")
	var deleted, registered atomic.Bool
	expires := time.Now().UTC().Add(time.Hour).Format(time.RFC3339)
	relay := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/__tunnel_gateway__":
			q := r.URL.Query()
			if q.Get("shareId") == "" || q.Get("sessionId") == "" || q.Get("accessMode") != "selected" || q.Get("allowedSubjectId") != "local-viewer" || q.Get("expiresAt") == "" || q.Get("sessionMode") != "view" || q.Has("allowsFork") || r.Header.Get("x-liveshare-owner-credential") != "offline-only" {
				t.Error("wrong registration scope")
				http.Error(w, "bad registration", 400)
				return
			}
			conn, err := websocket.Accept(w, r, nil)
			if err != nil {
				t.Error(err)
				return
			}
			registered.Store(true)
			defer conn.CloseNow()
			<-conn.CloseRead(r.Context()).Done()
		case "/__liveshare/requests":
			fmt.Fprintf(w, `{"version":1,"accessMode":"selected","allowedSubjectIds":["local-viewer"],"sessionMode":"view","allowsFork":false,"expiresAt":%q}`, expires)
		case "/__liveshare/owner-credential":
			fmt.Fprint(w, `{"supported":true}`)
		case "/__liveshare/audit":
			fmt.Fprint(w, `{"events":[{"id":"e1","action":"share.open","createdAt":"2026-01-01T00:00:00Z","detail":{"credential":"offline-only"}}]}`)
		case "/__liveshare/share":
			if r.Method != "DELETE" || r.URL.Query().Get("shareId") == "" {
				http.Error(w, "invalid removal", 400)
				return
			}
			deleted.Store(true)
			fmt.Fprint(w, `{"ok":true}`)
		default:
			fmt.Fprint(w, `{}`)
		}
	}))
	t.Cleanup(relay.Close)
	path := filepath.Join(dir, "liveshare")
	if err := os.MkdirAll(path, 0700); err != nil {
		t.Fatal(err)
	}
	credential := fmt.Sprintf(`{"relay":%q,"credential":"offline-only"}`, relay.URL)
	if err := os.WriteFile(filepath.Join(path, "owner-credential.json"), []byte(credential), 0600); err != nil {
		t.Fatal(err)
	}
	f := newExtensionFixture(t, driver, t.TempDir())
	if got := f.call("share/read", `{"action":"status"}`).(map[string]any); got["enabled"] != false {
		t.Fatal("reading status published a share")
	}
	f.reject("share/read", `{"action":"enable"}`)
	f.call("share/manage", `{"action":"enable"}`)
	f.reject("share/manage", `{"action":"create"}`)
	f.call("share/manage", fmt.Sprintf(`{"action":"setRelay","url":%q}`, relay.URL))
	created := f.call("share/manage", `{"action":"create","title":"temporary","allowedSubjectIds":["local-viewer"],"ttlMinutes":60}`).(map[string]any)
	id, _ := created["shareId"].(string)
	if !registered.Load() || id == "" || created["link"] != relay.URL+"/?shareId="+id || strings.Contains(fmt.Sprint(created), "offline-only") {
		t.Fatal("invalid relay result")
	}
	other := f.second()
	if list := other.call("share/read", `{"action":"list"}`).([]any); len(list) != 0 {
		t.Fatal("foreign share listed")
	}
	stop := fmt.Sprintf(`{"action":"stop","shareId":%q}`, id)
	other.reject("share/manage", stop)
	if deleted.Load() {
		t.Fatal("foreign share removed")
	}
	f.reject("share/manage", fmt.Sprintf(`{"action":"plugins","shareId":%q,"plugins":{"account":["quota"]}}`, id))
	f.call("share/manage", fmt.Sprintf(`{"action":"plugins","shareId":%q,"plugins":{}}`, id))
	f.call("share/manage", fmt.Sprintf(`{"action":"permissions","shareId":%q,"sessionMode":"view","allowsFork":false}`, id))
	workspace := f.call("workspace/manage", `{"action":"create","title":"shared"}`).(map[string]any)
	attach := fmt.Sprintf(`{"action":"attach","id":%q}`, workspace["id"])
	f.call("workspace/manage", attach)
	other.call("workspace/manage", attach)
	destination := other.call("workspace/read", `{"action":"list"}`).(map[string]any)["sessionId"]
	change := func(action string) string {
		return fmt.Sprintf(`{"action":%q,"shareId":%q,"destination":%q}`, action, id, destination)
	}
	f.call("share/manage", change("add"))
	if rows := other.call("share/read", `{"action":"list"}`).([]any); len(rows) != 1 || strings.Contains(fmt.Sprint(rows), "offline-only") {
		t.Fatal("missing associated session or unsafe viewer response")
	}
	f.call("share/manage", change("remove"))
	other.reject("share/manage", stop)
	audit := f.call("share/read", fmt.Sprintf(`{"action":"audit","shareId":%q}`, id))
	if got := fmt.Sprint(audit); !strings.Contains(got, "share.open") || strings.Contains(got, "offline-only") {
		t.Fatal("wrong audit projection")
	}
	f.call("share/manage", stop)
	if list := f.call("share/read", `{"action":"list"}`).([]any); len(list) != 0 || !deleted.Load() {
		t.Fatal("share was not revoked")
	}
	f.call("share/manage", `{"action":"clearRelay"}`)
}
