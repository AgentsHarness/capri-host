package rpc_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/rpc"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	"github.com/AgentsHarness/capri-host/internal/runtime"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type extensionFixture struct {
	t       *testing.T
	ctx     context.Context
	host    *runtime.Manager
	target  capri.Target
	actions map[string]protocol.Extension
	kind    string
}

func newExtensionFixture(t *testing.T, driver *rpc.Driver, cwd string) *extensionFixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 35*time.Second)
	t.Cleanup(cancel)
	host := runtime.New(runtime.Config{Dir: t.TempDir(), Preferred: driver.Kind}, driver)
	t.Cleanup(host.Shutdown)
	id, err := host.CreateSession(ctx, capri.SessionConfig{RuntimeID: driver.Kind, Cwd: cwd})
	if err != nil {
		t.Fatal(err)
	}
	actions := make(map[string]protocol.Extension)
	for _, action := range host.SessionExtensions() {
		actions[action.Name] = action
	}
	return &extensionFixture{t: t, ctx: ctx, host: host, target: capri.Target{SessionID: id, Cwd: cwd}, kind: driver.Kind, actions: actions}
}

func (f *extensionFixture) call(name, body string) any {
	f.t.Helper()
	action, ok := f.actions[name]
	if !ok {
		f.t.Fatalf("missing action %q", name)
	}
	value, err := f.host.RunSessionExtension(f.ctx, f.target, f.kind, action, json.RawMessage(body))
	if err != nil {
		f.t.Fatalf("%s %s: %v", name, body, err)
	}
	return value
}

func (f *extensionFixture) second() *extensionFixture {
	f.t.Helper()
	id, err := f.host.CreateSession(f.ctx, capri.SessionConfig{RuntimeID: f.kind, Cwd: f.target.Cwd})
	if err != nil {
		f.t.Fatal(err)
	}
	other := *f
	other.target.SessionID = id
	return &other
}

func (f *extensionFixture) reject(name, body string) {
	f.t.Helper()
	value, err := f.host.RunSessionExtension(f.ctx, f.target, f.kind, f.actions[name], json.RawMessage(body))
	if err == nil {
		f.t.Fatalf("unexpected success %s %s: %v", name, body, value)
	}
}

// Exercise both the unsolicited turn on the live ACP connection and replay
// from the native log after the process holding the scheduler has exited.
func TestNativeHarnessSchedule(t *testing.T) {
	driver := controlDriver(t, "dsh", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if !strings.Contains(string(body), "capri-reminder") {
			t.Error("missing scheduled input")
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, `data: {"choices":[{"index":0,"delta":{"role":"assistant","content":"reminder-answer"}}]}`+"\n\n")
		fmt.Fprint(w, `data: {"choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":12,"completion_tokens":4,"total_tokens":16}}`+"\n\ndata: [DONE]\n\n")
	})
	f := newExtensionFixture(t, driver, t.TempDir())
	events, unsubscribe := f.host.Subscribe()
	defer unsubscribe()
	result := f.call("schedule/manage", `{"action":"create","title":"test","kind":"after","seconds":600,"target":"current","prompt":"capri-reminder"}`).(map[string]any)
	id := result["id"].(string)
	f.call("schedule/manage", fmt.Sprintf(`{"action":"run","id":%q}`, id))
	var timeline strings.Builder
	for {
		select {
		case e := <-events:
			if e["sessionId"] != f.target.SessionID {
				continue
			}
			b, _ := json.Marshal(e)
			timeline.Write(b)
			if e["type"] != "done" {
				continue
			}
			if !strings.Contains(timeline.String(), "capri-reminder") || !strings.Contains(timeline.String(), "reminder-answer") || f.host.SessionStateOf(f.target.SessionID).Busy {
				t.Fatalf("live delivery: %s", timeline.String())
			}
			history := f.call("schedule/read", fmt.Sprintf(`{"action":"history","id":%q}`, id))
			raw, _ := json.Marshal(history)
			if !strings.Contains(string(raw), "messageId") {
				t.Fatalf("missing receipt: %s", raw)
			}
			f.host.Shutdown()
			cold := runtime.New(runtime.Config{Dir: t.TempDir(), Preferred: "dsh"}, &rpc.Driver{Kind: "dsh", Bin: driver.Bin, Env: driver.Env})
			defer cold.Shutdown()
			rows, _, _, err := cold.ListSessions(f.ctx)
			if err != nil || len(rows) != 1 {
				t.Fatalf("scheduled session missing on disk: %v %v", rows, err)
			}
			row := rows[0].(map[string]any)
			page, err := cold.SessionUpdates(f.ctx, row["sessionId"].(string), row["cwd"].(string))
			raw, _ = json.Marshal(page.Updates)
			if err != nil || len(page.PromptStarts) != 1 || !strings.Contains(string(raw), "capri-reminder") || strings.Count(string(raw), "reminder-answer") != 1 {
				t.Fatalf("replay: %v %.1200s", err, raw)
			}
			return
		case <-f.ctx.Done():
			t.Fatalf("scheduled turn did not finish: %.2200s", timeline.String())
		}
	}
}

func TestNativeHarnessStaleReview(t *testing.T) {
	driver, dir := nativeRPCDriver(t, "dsh")
	if err := os.WriteFile(filepath.Join(dir, "gh"), []byte("#!/bin/sh\necho 'stale head (HTTP 409)' >&2\nexit 1\n"), 0700); err != nil {
		t.Fatal(err)
	}
	for i, entry := range driver.Env {
		if path, ok := strings.CutPrefix(entry, "RPC_BIN_DIR="); ok {
			driver.Env[i] = "RPC_BIN_DIR=" + dir + ":" + path
		}
	}
	f := newExtensionFixture(t, driver, dir)
	request := json.RawMessage(`{"action":"merge","url":"https://github.com/capri-fixture/example/pull/7","headSha":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","method":"squash"}`)
	value, err := f.host.RunSessionExtension(f.ctx, f.target, f.kind, f.actions["review/manage"], request)
	var conflict *protocol.HTTPError
	if !errors.As(err, &conflict) || conflict.Code != 409 {
		t.Fatalf("stale review should fail: %v, %v", value, err)
	}
}

func TestNativeHarnessScheduleEdits(t *testing.T) {
	driver, cwd := nativeRPCDriver(t, "dsh")
	f := newExtensionFixture(t, driver, cwd)
	task := f.call("schedule/manage", `{"action":"create","title":"later","kind":"after","seconds":3600,"prompt":"test"}`).(map[string]any)
	id := task["id"].(string)
	query := `{"action":"list","currentOnly":true}`
	list := f.call("schedule/read", query).(map[string]any)
	if list["currentOnly"] != true || !strings.Contains(fmt.Sprint(list["items"]), id) {
		t.Fatal(list)
	}
	change := func(revision string) string {
		return fmt.Sprintf(`{"action":"update","id":%q,"expectedUpdatedAt":%q,"active":false,"currentOnly":true}`, id, revision)
	}
	other := f.second()
	if foreign := other.call("schedule/read", query); strings.Contains(fmt.Sprint(foreign), id) {
		t.Fatalf("another session's schedule leaked: %v", foreign)
	}
	other.reject("schedule/manage", change(task["updatedAt"].(string)))
	f.reject("schedule/manage", change("2020-01-01T00:00:00.000Z"))
	paused := f.call("schedule/manage", change(task["updatedAt"].(string))).(map[string]any)
	if paused["status"] != "paused" {
		t.Fatal(paused)
	}
	f.call("schedule/manage", `{"action":"clear"}`)
	view := fmt.Sprintf(`{"action":"view","id":%q}`, id)
	if f.call("schedule/read", view).(map[string]any)["status"] != "paused" {
		t.Fatal("clearing ended tasks removed a paused schedule")
	}
	f.call("schedule/manage", fmt.Sprintf(`{"action":"delete","id":%q}`, id))
	f.reject("schedule/read", view)
}

func TestNativeHarnessScheduleRestart(t *testing.T) {
	delivered := make(chan string, 2)
	driver := controlDriver(t, "dsh", func(w http.ResponseWriter, r *http.Request) {
		input, _ := io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, `data: {"choices":[{"index":0,"delta":{"role":"assistant","content":"woke-up"}}]}`+"\n\n")
		fmt.Fprint(w, `data: {"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`+"\n\ndata: [DONE]\n\n")
		delivered <- string(input)
	})
	f := newExtensionFixture(t, driver, t.TempDir())
	f.call("schedule/manage", `{"action":"create","title":"wake","kind":"after","seconds":5,"target":"current","prompt":"after-restart"}`)
	f.host.Shutdown()
	// The first process fails before initialize. There is no live peer or
	// future user request to wake the scheduler up for another attempt.
	bin := filepath.Join(filepath.Dir(driver.Bin), "retry-cli")
	wrapper := `#!/bin/sh
if mkdir "$RPC_HOME/first-attempt" 2>/dev/null
then
  exit 1
fi
exec "$RPC_HOME/cli" "$@"
`
	if err := os.WriteFile(bin, []byte(wrapper), 0700); err != nil {
		t.Fatal(err)
	}
	cold := runtime.New(runtime.Config{Dir: t.TempDir(), Preferred: "dsh"}, &rpc.Driver{Kind: "dsh", Bin: bin, Env: driver.Env})
	defer cold.Shutdown()
	cold.StartDrivers(f.ctx)
	select {
	case message := <-delivered:
		if !strings.Contains(message, "after-restart") {
			t.Fatal("activation received an unrelated prompt")
		}
	case <-time.After(13 * time.Second):
		t.Fatal("scheduler failed to restore the timed delivery without an attached session")
	}
	for {
		rows, _, _, err := cold.ListSessions(f.ctx)
		if err == nil && len(rows) == 1 {
			row := rows[0].(map[string]any)
			page, err := cold.SessionUpdates(f.ctx, row["sessionId"].(string), row["cwd"].(string))
			data, _ := json.Marshal(page.Updates)
			if err == nil && strings.Contains(string(data), "woke-up") {
				return
			}
		}
		select {
		case <-f.ctx.Done():
			t.Fatal("scheduled answer not committed to native session")
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func TestNativeHarnessRecipient(t *testing.T) {
	driver := controlDriver(t, "dsh", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		label := "unexpected"
		// The second request contains the transcript of the first delivery.
		for _, name := range []string{"cold", "side", "warm"} {
			if strings.Contains(string(body), name+"-payload") {
				label = name
				break
			}
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprintf(w, `data: {"choices":[{"index":0,"delta":{"role":"assistant","content":"%s-response"}}]}`+"\n\n", label)
		fmt.Fprint(w, `data: {"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`+"\n\ndata: [DONE]\n\n")
	})
	// Native DSH resolves symlinks. The Host must keep the public path and ID.
	cwd := filepath.Join(t.TempDir(), "workspace")
	if err := os.Symlink(t.TempDir(), cwd); err != nil {
		t.Fatal(err)
	}
	f := newExtensionFixture(t, driver, cwd)
	f.host.StartDrivers(f.ctx)
	other := f.second()
	dest := other.call("workspace/read", `{"action":"list"}`).(map[string]any)["sessionId"].(string)
	events, unsub := f.host.Subscribe()
	defer unsub()
	send := func(label string) {
		t.Helper()
		req := fmt.Sprintf(`{"action":"relay","destination":%q,"text":"%s-payload"}`, dest, label)
		reply := f.call("workspace/manage", req).(map[string]any)
		if reply["isError"] != false {
			t.Fatal(reply)
		}
	}
	send("warm")
	var live strings.Builder
	timeout := time.After(6 * time.Second)
	for {
		select {
		case e := <-events:
			if e["sessionId"] != other.target.SessionID {
				continue
			}
			raw, _ := json.Marshal(e)
			live.Write(raw)
			if e["type"] != "done" {
				continue
			}
		case <-timeout:
			t.Fatalf("missing live turn: %.800s", live.String())
		}
		break
	}
	if !strings.Contains(live.String(), "warm-payload") || !strings.Contains(live.String(), "warm-response") {
		t.Fatalf("live: %.900s", live.String())
	}
	if _, err := f.host.CloseSession(f.ctx, other.target.SessionID); err != nil {
		t.Fatal(err)
	}
	choices := f.call("workspace/read", `{"action":"sessions","scope":"other"}`).(map[string]any)
	items := choices["items"].([]any)
	if len(items) != 1 || items[0].(map[string]any)["id"] != dest || items[0].(map[string]any)["live"] != false {
		t.Fatal("recipient lookup changed or activated the target", choices)
	}
	send("cold")
	// Do not reload the catalog here. The writer must announce its own commit.
	timeout = time.After(6 * time.Second)
	for {
		select {
		case e := <-events:
			params, _ := e["params"].(map[string]any)
			if e["type"] != "sessions_changed" || params["historySessionId"] != other.target.SessionID {
				continue
			}
			page, err := f.host.SessionUpdates(f.ctx, other.target.SessionID, cwd)
			if err != nil {
				t.Fatal(err)
			}
			raw, _ := json.Marshal(page.Updates)
			if !strings.Contains(string(raw), "cold-response") {
				continue
			}
			if len(page.PromptStarts) != 2 || strings.Count(string(raw), "cold-payload") != 1 || strings.Count(string(raw), "warm-response") != 1 {
				t.Fatalf("incorrect replay: %.1200s", raw)
			}
		case <-timeout:
			t.Fatal("closed recipient did not publish its committed turn")
		}
		break
	}
	if resumed := other.call("workspace/read", `{"action":"list"}`).(map[string]any)["sessionId"]; resumed != dest {
		t.Fatal("reopened the wrong recipient", resumed, dest)
	}
	side := f.call("sidechat/manage", `{"action":"create","title":"test","text":"side-payload"}`).(map[string]any)
	if side["messageId"] == nil {
		t.Fatal(side)
	}
	req := fmt.Sprintf(`{"action":"read","id":%q}`, side["id"])
	other.reject("sidechat/read", req)
	for {
		info := f.call("sidechat/read", req).(map[string]any)
		if info["status"] == "idle" && strings.Contains(fmt.Sprint(info["items"]), "side-response") {
			break
		}
		select {
		case <-f.ctx.Done():
			t.Fatalf("missing side reply: %.500v", info)
		case <-time.After(50 * time.Millisecond):
		}
	}
	rows, _, _, err := f.host.ListSessions(f.ctx)
	if err != nil || len(rows) != 2 {
		t.Fatal("side conversation leaked into the main list", rows, err)
	}
}

func TestNativeHarnessMarket(t *testing.T) {
	driver, cwd := nativeRPCDriver(t, "dsh")
	f := newExtensionFixture(t, driver, cwd)
	index := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"format":1,"title":"Local","plugins":[{"name":"capri-fixture","versions":[{"version":"1.0.0","source":{"type":"npm"},"publishTimestamp":1}]}]}`)
	}))
	defer index.Close()
	url := index.URL + "/index.json"
	f.call("plugins/manage", fmt.Sprintf(`{"action":"marketAdd","url":%q}`, url))
	result := f.call("plugins/inspect", fmt.Sprintf(`{"action":"marketSearch","url":%q,"text":"fixture"}`, url))
	data, _ := json.Marshal(result)
	if !strings.Contains(string(data), "capri-fixture@1.0.0") {
		t.Fatalf("missing installation target: %s", data)
	}
	f.call("plugins/manage", fmt.Sprintf(`{"action":"marketRemove","url":%q}`, url))
	if rows := f.call("plugins/inspect", `{"action":"markets"}`).([]any); len(rows) != 0 {
		t.Fatal(rows)
	}
}

func harnessAnswer(t *testing.T, answer string) *extensionFixture {
	t.Helper()
	driver := controlDriver(t, "dsh", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprintf(w, `data: {"choices":[{"index":0,"delta":{"role":"assistant","content":%q}}]}`+"\n\n", answer)
		fmt.Fprint(w, `data: {"choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":12,"completion_tokens":4,"total_tokens":16}}`+"\n\ndata: [DONE]\n\n")
	})
	f := newExtensionFixture(t, driver, t.TempDir())
	events, unsubscribe := f.host.Subscribe()
	defer unsubscribe()
	if _, _, err := f.host.PromptWithOpts(f.ctx, f.target.SessionID, []capri.ContentBlock{{"type": "text", "text": "local-example"}}, capri.PromptOpts{}); err != nil {
		t.Fatal(err)
	}
	for {
		select {
		case event := <-events:
			if event["sessionId"] == f.target.SessionID && event["type"] == "done" {
				return f
			}
		case <-f.ctx.Done():
			t.Fatal(f.ctx.Err())
		}
	}
}

func TestNativeHarnessCordisAfterWorkflow(t *testing.T) {
	f := harnessAnswer(t, "local parent")
	defined := f.call("plugins/manage", `{"action":"cordisDefine","name":"Inspect","purpose":"fixture","code":"return { apply(ctx) {} }"}`).(map[string]any)
	before := f.host.SessionStateOf(f.target.SessionID).LastActiveAt
	result := f.call("workflows/manage", `{"action":"run","name":"local","description":"local","script":"return 17","background":false}`).(map[string]any)
	if result["isError"] != false {
		t.Fatal(result)
	}
	deadline := time.Now().Add(4 * time.Second)
	for f.host.SessionStateOf(f.target.SessionID).LastActiveAt <= before {
		if time.Now().After(deadline) {
			t.Fatal("workflow was not reflected in the native archive")
		}
		if _, _, _, err := f.host.ListSessions(f.ctx); err != nil {
			t.Fatal(err)
		}
		time.Sleep(30 * time.Millisecond)
	}
	read := fmt.Sprintf(`{"action":"cordisRead","pluginId":%q}`, defined["pluginId"])
	got := f.call("plugins/inspect", read).(map[string]any)
	if got["packageId"] != defined["packageId"] || got["name"] != "Inspect" {
		t.Fatal(got)
	}
}

func TestNativeHarnessFeedback(t *testing.T) {
	f := harnessAnswer(t, "offline-feedback")
	policy := f.call("settings/read", `{"action":"logPolicy"}`).(map[string]any)
	if policy["feedbackSharing"] != "disabled" {
		t.Fatal("feedback fixture requires the isolated telemetry profile")
	}
	updated := f.call("settings/manage", `{"action":"logUpload","enabled":false,"revision":0}`).(map[string]any)
	if updated["sessionLogUpload"] != false || updated["revision"] == policy["revision"] {
		t.Fatal(updated)
	}
	f.reject("settings/manage", `{"action":"logUpload","enabled":true,"revision":0}`)
	messages := f.call("review/read", `{"action":"messages"}`).(map[string]any)["items"].([]any)
	if len(messages) != 1 || messages[0].(map[string]any)["preview"] != "offline-feedback" {
		t.Fatal(messages)
	}
	id := messages[0].(map[string]any)["messageId"]
	rate := fmt.Sprintf(`{"action":"rate","messageId":%q,"rating":"positive","category":"task-result"}`, id)
	f.second().reject("review/manage", rate)
	item := f.call("review/manage", rate).(map[string]any)
	if item["messageId"] != id || item["version"] == nil || item["category"] != "task-result" {
		t.Fatal(item)
	}
	f.reject("review/manage", fmt.Sprintf(`{"action":"rate","messageId":%q,"rating":"negative","ifVersion":"stale"}`, id))
	f.call("review/manage", fmt.Sprintf(`{"action":"unrate","messageId":%q,"ifVersion":%q}`, id, item["version"]))
	if rows := f.call("review/read", `{"action":"feedback"}`).(map[string]any)["items"].([]any); len(rows) != 0 {
		t.Fatal(rows)
	}
}

func TestNativeHarnessActionCard(t *testing.T) {
	example := "```action-card\n" + `{"action":"enable_official_plugin","title":"Fixture","brief":"Local","details":{"name":"fixture"}}` + "\n```"
	f := harnessAnswer(t, example)
	read := func() map[string]any {
		t.Helper()
		rows, _ := f.call("plugins/inspect", `{"action":"cards"}`).([]any)
		if len(rows) != 1 {
			t.Fatalf("unexpected proposals: %v", rows)
		}
		return rows[0].(map[string]any)
	}
	card := read()
	id, _ := card["cardId"].(string)
	if id == "" || card["decision"] != nil {
		t.Fatal(card)
	}
	f.reject("plugins/inspect", fmt.Sprintf(`{"action":"cardPlugin","cardId":%q}`, id))
	request := fmt.Sprintf(`{"action":"cardAct","cardId":%q,"verb":"dismiss"}`, id)
	f.second().reject("plugins/manage", request)
	f.call("plugins/manage", request)
	if decision, _ := read()["decision"].(map[string]any); decision["phase"] != "dismissed" || decision["cardId"] != id {
		t.Fatal(decision)
	}
}

func TestNativeHarnessLocalHost(t *testing.T) {
	driver, cwd := nativeRPCDriver(t, "dsh")
	f := newExtensionFixture(t, driver, cwd)
	list := f.call("hosts/read", `{"action":"list"}`).(map[string]any)
	handle := list["selection"].(map[string]any)["host"]
	info := f.call("hosts/manage", fmt.Sprintf(`{"action":"inspect","host":%q}`, handle)).(map[string]any)
	if info["handle"] != handle || info["local"] != true || info["platform"] == nil {
		t.Fatalf("local host: %v", info)
	}
}

func TestNativeHarnessTerminal(t *testing.T) {
	driver, cwd := nativeRPCDriver(t, "dsh")
	f := newExtensionFixture(t, driver, cwd)
	other := f.second()
	access := `{"action":"panelTools","enabled":true}`
	revoke := `{"action":"panelTools","enabled":false}`
	list := `{"action":"read","name":"user_terminal_list"}`
	f.reject("tools/read", list)
	terminal := f.call("terminal/manage", `{"action":"panelOpen","shellPath":"/bin/bash"}`).(map[string]any)
	id := terminal["streamId"].(string)
	other.reject("terminal/read", fmt.Sprintf(`{"action":"panelList","streamId":%q}`, id))
	other.reject("terminal/manage", fmt.Sprintf(`{"action":"panelClose","streamId":%q}`, id))
	f.call("terminal/manage", fmt.Sprintf(`{"action":"panelResize","streamId":%q,"cols":110,"rows":35}`, id))
	f.call("terminal/manage", fmt.Sprintf(`{"action":"panelInput","streamId":%q,"text":"echo capri-$((10+7))","newline":true}`, id))
	f.call("terminal/manage", access)
	f.call("tools/read", list)
	other.reject("tools/read", list)
	other.call("terminal/manage", access)
	other.call("terminal/manage", revoke)
	other.reject("tools/read", list)
	for {
		view := f.call("tools/manage", fmt.Sprintf(`{"action":"call","name":"user_terminal_read","args":{"id":%q}}`, id))
		raw, _ := json.Marshal(view)
		if strings.Contains(string(raw), "capri-17") {
			break
		}
		select {
		case <-f.ctx.Done():
			t.Fatalf("no terminal output: %s", raw)
		case <-time.After(100 * time.Millisecond):
		}
	}
	f.call("terminal/manage", revoke)
	f.reject("tools/read", list)
	f.call("terminal/manage", fmt.Sprintf(`{"action":"panelClose","streamId":%q}`, id))
	if rows := f.call("terminal/read", `{"action":"panelList"}`).([]any); len(rows) != 0 {
		t.Fatal(rows)
	}
}

func TestNativeHarnessPresets(t *testing.T) {
	driver, cwd := nativeRPCDriver(t, "dsh")
	f := newExtensionFixture(t, driver, cwd)
	other := f.second()
	preview := func(want string) {
		t.Helper()
		modes, err := f.host.RuntimeModes(f.ctx, capri.RuntimeModesRequest{RuntimeID: "dsh"}, nil)
		found := false
		for _, preset := range modes.AgentPresets {
			if preset.ID == want {
				found = true
			}
		}
		if err != nil || modes.AgentPreset != want || !found {
			t.Fatalf("draft default: want %q, got %+v, %v", want, modes, err)
		}
	}
	preview("standard")
	f.call("agents/manage", `{"action":"save","id":"sample","name":"Test","plugins":[]}`)
	f.call("agents/manage", `{"action":"default","id":"sample"}`)
	preview("sample")
	f.call("agents/manage", `{"action":"reset"}`)
	preview("standard")
	other.call("agents/manage", `{"action":"select","id":"sample"}`)
	remove := `{"action":"remove","id":"sample"}`
	f.reject("agents/manage", remove)
	if _, err := f.host.CloseSession(f.ctx, other.target.SessionID); err != nil {
		t.Fatal(err)
	}
	f.reject("agents/manage", remove)
	row := other.call("agents/inspect", `{"action":"list"}`).(map[string]any)
	if row["active"] != "sample" {
		t.Fatalf("lost selected preset after resume: %v", row)
	}
	f.call("agents/manage", `{"action":"save","id":"unused","name":"Unused","plugins":[]}`)
	f.call("agents/manage", `{"action":"remove","id":"unused"}`)
}
