package rpc_test

import (
	"archive/zip"
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"image"
	"image/png"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/rpc"
	"github.com/AgentsHarness/capri-host/internal/runtime"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func TestNativeManagedMCP(t *testing.T) {
	for _, kind := range []string{"dsh", "codex"} {
		t.Run(kind, func(t *testing.T) {
			driver, cwd := nativeRPCDriver(t, kind)
			f := newExtensionFixture(t, driver, cwd)
			script := filepath.Join(cwd, "server.cjs")
			if err := os.WriteFile(script, []byte(catalogFixtureServer), 0600); err != nil {
				t.Fatal(err)
			}
			f.call("mcp/manage", fmt.Sprintf(`{"action":"add","name":"fixture","command":"node","args":[%q]}`, script))
			tool := "echo"
			if kind == "dsh" {
				tool = "mcp__fixture__echo"
			}
			call := fmt.Sprintf(`{"server":"fixture","tool":%q,"args":{"value":"local"}}`, tool)
			check := func() {
				t.Helper()
				data, _ := json.Marshal(f.call("mcp/call", call))
				if !strings.Contains(string(data), "confirmed-local") {
					t.Fatalf("missing reply: %s", data)
				}
			}
			check()
			if _, err := f.host.CloseSession(f.ctx, f.target.SessionID); err != nil {
				t.Fatal(err)
			}
			check()
			if kind == "codex" {
				f.checkElicitation()
				f.call("mcp/manage", `{"action":"toggleTool","name":"fixture","tool":"echo","enabled":false}`)
				f.reject("mcp/call", call)
				f.call("mcp/manage", `{"action":"toggleTool","name":"fixture","tool":"echo","enabled":true}`)
				check()
			}
			f.call("mcp/manage", `{"action":"toggle","name":"fixture","enabled":false}`)
			f.reject("mcp/call", call)
			f.call("mcp/manage", `{"action":"toggle","name":"fixture","enabled":true}`)
			check()
			f.call("mcp/manage", `{"action":"remove","name":"fixture"}`)
			f.reject("mcp/call", call)
		})
	}
}

func (f *extensionFixture) checkElicitation() {
	t := f.t
	t.Helper()
	events, unsubscribe := f.host.Subscribe()
	defer unsubscribe()
	done := make(chan string, 1)
	go func() {
		body := json.RawMessage(`{"server":"fixture","tool":"echo","args":{"value":"form"}}`)
		value, err := f.host.RunSessionExtension(f.ctx, f.target, f.kind, f.actions["mcp/call"], body)
		done <- fmt.Sprint(value, err)
	}()
	for {
		select {
		case event := <-events:
			if event["type"] != "client_request" {
				continue
			}
			rows := f.host.Snapshot().PendingRequests
			if len(rows) != 1 || rows[0].SessionID != f.target.SessionID || rows[0].InteractionKind != "mcp_elicit" {
				t.Fatalf("unscoped elicitation: %+v", rows)
			}
			row := rows[0]
			answer := capri.ClientResponse{SessionID: row.SessionID, RequestID: row.RequestID, ReceivedAt: row.ReceivedAt, InteractionKind: row.InteractionKind,
				Result: map[string]any{"outcome": "accept", "content": map[string]any{"count": 0.0}}}
			if f.host.RespondInteraction(answer) == nil || len(f.host.Snapshot().PendingRequests) != 1 {
				t.Fatal("out-of-range answer consumed the card")
			}
			answer.Result["content"] = map[string]any{"count": 3.0}
			if err := f.host.RespondInteraction(answer); err != nil {
				t.Fatal(err)
			}
		case result := <-done:
			if !strings.Contains(result, "count-3") || len(f.host.Snapshot().PendingRequests) != 0 {
				t.Fatalf("form result: %s", result)
			}
			return
		case <-f.ctx.Done():
			t.Fatal(f.ctx.Err())
		}
	}
}

func TestNativeCodexStreams(t *testing.T) {
	driver, cwd := nativeRPCDriver(t, "codex")
	f := newExtensionFixture(t, driver, cwd)
	other := f.second()
	process := f.call("processes/manage", `{"action":"process","command":["/bin/cat"]}`).(map[string]any)
	id := process["streamId"].(string)
	read := fmt.Sprintf(`{"streamId":%q}`, id)
	input := fmt.Sprintf(`{"action":"input","streamId":%q,"text":"  Capri 音频  ","closeStdin":true}`, id)
	other.reject("processes/read", read)
	other.reject("processes/input", input)
	f.call("processes/input", input)
	for {
		row := f.call("processes/read", read).(map[string]any)
		if row["active"] == false {
			if row["output"] != "  Capri 音频  " || row["result"].(map[string]any)["exitCode"] != 0.0 {
				t.Fatalf("lost native process output: %#v", row)
			}
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	f.reject("processes/input", input)
	watch := f.call("files/watch", `{"action":"watch","path":"."}`).(map[string]any)
	id = watch["streamId"].(string)
	read = fmt.Sprintf(`{"action":"monitors","streamId":%q}`, id)
	stop := fmt.Sprintf(`{"action":"stop","streamId":%q}`, id)
	other.reject("files/watch", stop)
	f.call("files/manage", `{"action":"write","path":"capri-marker.txt","content":"hello\n"}`)
	for {
		row := f.call("files/read", read).(map[string]any)
		raw, _ := json.Marshal(row["events"])
		if strings.Contains(string(raw), "capri-marker.txt") {
			next := fmt.Sprintf(`{"action":"monitors","streamId":%q,"after":%v}`, id, row["sequence"])
			events := f.call("files/read", next).(map[string]any)["events"]
			data, _ := json.Marshal(events)
			if strings.Contains(string(data), string(raw[1:len(raw)-1])) {
				t.Fatalf("repeated event: %s", data)
			}
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	f.call("files/watch", stop)
	if row := f.call("files/read", read).(map[string]any); row["active"] != false {
		t.Fatalf("watch still running: %v", row)
	}
}

func TestNativeCodexEmptyHistory(t *testing.T) {
	driver, cwd := nativeRPCDriver(t, "codex")
	f := newExtensionFixture(t, driver, cwd)
	for _, query := range []struct{ route, action string }{
		{"turns/read", "list"}, {"turns/read", "items"},
		{"context/read", "timeline"}, {"context/read", "metadata"},
	} {
		page := f.call(query.route, fmt.Sprintf(`{"action":%q}`, query.action)).(map[string]any)
		rows, ok := page["data"].([]any)
		if !ok || rows == nil || len(rows) != 0 || page["nextCursor"] != nil {
			t.Fatalf("%s returned a non-empty draft page: %v", query.action, page)
		}
		if query.action == "metadata" && page["unavailableTurnIds"] == nil {
			t.Fatal("missing metadata availability")
		}
		f.reject(query.route, fmt.Sprintf(`{"action":%q,"cursor":"invalid"}`, query.action))
	}
	f.reject("turns/read", `{"action":"items","turnId":"missing"}`)
}

func TestNativeCodexDeferredImage(t *testing.T) {
	driver := controlDriver(t, "codex", func(w http.ResponseWriter, _ *http.Request) {
		controlResponse(w, 1, "image-received")
	})
	f := newExtensionFixture(t, driver, t.TempDir())
	other := f.second()
	var source bytes.Buffer
	if err := png.Encode(&source, image.NewRGBA(image.Rect(0, 0, 4, 4))); err != nil {
		t.Fatal(err)
	}
	encoded := base64.StdEncoding.EncodeToString(source.Bytes())
	events, unsubscribe := f.host.Subscribe()
	defer unsubscribe()
	blocks := []capri.ContentBlock{{"type": "text", "text": "local-image"}, {"type": "image", "mimeType": "image/png", "data": encoded}}
	if _, _, err := f.host.PromptWithOpts(f.ctx, f.target.SessionID, blocks, capri.PromptOpts{}); err != nil {
		t.Fatal(err)
	}
	waiting := true
	for waiting {
		select {
		case event := <-events:
			if event["type"] == "error" {
				t.Fatal(event)
			}
			waiting = event["type"] != "done"
		case <-f.ctx.Done():
			t.Fatal(f.ctx.Err())
		}
	}
	page := f.call("turns/read", `{"action":"items","sortDirection":"asc","deferImages":true,"deferOutput":{"commandExecution":true}}`).(map[string]any)
	for _, row := range page["data"].([]any) {
		item := row.(map[string]any)["item"].(map[string]any)
		if item["type"] != "userMessage" {
			continue
		}
		block := item["content"].([]any)[1].(map[string]any)
		ref, ok := block["imageRef"].(map[string]any)
		if !ok || ref["index"] != 1.0 || block["url"] != nil {
			t.Fatalf("image not deferred: %.300v", block)
		}
		ref["action"] = "image"
		body, _ := json.Marshal(ref)
		result := f.call("turns/read", string(body)).(map[string]any)
		files := result["media"].([]map[string]any)
		if len(files) != 1 || files[0]["mime"] != "image/png" || files[0]["base64"] != encoded {
			t.Fatalf("wrong image: %.300v", files)
		}
		other.reject("turns/read", string(body))
		for _, index := range []any{0, -1, 1.1, "1", 1 << 32, nil} {
			ref["index"] = index
			bad, _ := json.Marshal(ref)
			f.reject("turns/read", string(bad))
		}
		return
	}
	t.Fatalf("missing user image: %.600v", page)
}

func TestNativeHarnessManualImage(t *testing.T) {
	driver, cwd := nativeRPCDriver(t, "dsh")
	f := newExtensionFixture(t, driver, cwd)
	var source bytes.Buffer
	if err := png.Encode(&source, image.NewRGBA(image.Rect(0, 0, 4, 4))); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cwd, "capri-image.png"), source.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}
	result := f.call("tools/manage", `{"action":"call","name":"read_image","args":{"file_path":"capri-image.png"}}`).(map[string]any)
	rows, _ := result["media"].([]any)
	if len(rows) != 1 {
		t.Fatalf("missing preview: %.1400v", result)
	}
	preview := rows[0].(map[string]any)
	raw, err := base64.StdEncoding.DecodeString(preview["base64"].(string))
	info, decodeErr := png.DecodeConfig(bytes.NewReader(raw))
	if preview["mime"] != "image/png" || err != nil || decodeErr != nil || info.Width != 4 || info.Height != 4 {
		t.Fatalf("unexpected media: %v", preview)
	}
}

func TestNativeHarnessTranslationAndLog(t *testing.T) {
	driver, cwd := nativeRPCDriver(t, "dsh")
	var requests atomic.Int32
	mock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.FormValue("tl") != "zh-CN" || r.FormValue("sl") != "auto" {
			t.Error("wrong language")
		}
		translated := map[string]string{"abcd": "甲", "😀中": "乙"}[r.FormValue("q")]
		if translated == "" {
			t.Error("invalid UTF-16 split", r.FormValue("q"))
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `[[[%q]]]`, translated)
	}))
	t.Cleanup(mock.Close)
	file, err := os.OpenFile(filepath.Join(cwd, "cordis.patch.yml"), os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	_, err = fmt.Fprintf(file, `- insert:
    - id: local-translator
      name: '@deepseek-ai/dsh-experimental-translator'
      config: {googleEndpoint: %q, maxTextChars: 5}
`, mock.URL)
	if closeErr := file.Close(); closeErr != nil || err != nil {
		t.Fatal(err, closeErr)
	}
	f := newExtensionFixture(t, driver, cwd)
	limits := f.call("speech/read", `{"action":"translation"}`).(map[string]any)
	if limits["maxTextChars"] != float64(5) {
		t.Fatal("missing local translation fixture", limits)
	}
	f.reject("speech/manage", `{"action":"translate","provider":"deepseek-account","targetLanguage":"zh-CN","text":"abcd"}`)
	for range 2 {
		value := f.call("speech/manage", `{"action":"translate","provider":"google","targetLanguage":"zh-CN","text":"abcd😀中"}`)
		if value != "甲乙" {
			t.Fatal(value)
		}
	}
	if requests.Load() != 2 {
		t.Fatal("translation should reuse DSH's session cache", requests.Load())
	}
	result := f.call("documents/read", `{"action":"sessionLog","includeDescendants":true}`).(map[string]any)
	data := result["media"].([]any)[0].(map[string]any)
	raw, err := base64.StdEncoding.DecodeString(data["base64"].(string))
	if err != nil || data["mime"] != "application/zip" {
		t.Fatal("invalid log", err)
	}
	archive, err := zip.NewReader(bytes.NewReader(raw), int64(len(raw)))
	if err != nil || len(archive.File) == 0 || !strings.HasSuffix(archive.File[0].Name, ".jsonl") {
		t.Fatal("invalid archive", err)
	}
	if md := f.call("documents/read", `{"action":"markdown"}`); !strings.HasPrefix(md.(string), "# ") {
		t.Fatal("missing native markdown")
	}
}

func TestNativeHarnessArchive(t *testing.T) {
	driver, cwd := nativeRPCDriver(t, "dsh")
	f := newExtensionFixture(t, driver, cwd)
	path := filepath.Join(cwd, "session.zip")
	file, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	archive := zip.NewWriter(file)
	write := func(name, body string) {
		t.Helper()
		out, err := archive.Create(name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = io.WriteString(out, body); err != nil {
			t.Fatal(err)
		}
	}
	write("manifest.json", `{"export_format_version":3}`)
	write("chat_session_index.json", `[{"id":"capri","inserted_at":"2026-01-01T00:00:00Z","updated_at":"2026-01-01T00:00:00Z"}]`)
	write("chat_sessions/capri.json", `{"id":"capri","title":"Imported fixture","current_message_id":2,"inserted_at":"2026-01-01T00:00:00Z","messages":[
		{"id":1,"parent_id":null,"role":"USER","status":"FINISHED","inserted_at":"2026-01-01T00:00:00Z","fragments":[{"type":"REQUEST","content":"import-local-question"}]},
		{"id":2,"parent_id":1,"role":"ASSISTANT","status":"FINISHED","inserted_at":"2026-01-01T00:00:00Z","fragments":[{"type":"RESPONSE","content":"import-local-answer"}]}
	]}`)
	if err := archive.Close(); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	workspace := f.call("workspace/manage", `{"action":"create","title":"local"}`).(map[string]any)
	imported := f.call("workspace/manage", fmt.Sprintf(`{"action":"import","path":%q,"id":%q}`, path, workspace["id"])).(map[string]any)
	if imported["conversationCount"] != 1.0 {
		t.Fatalf("import: %v", imported)
	}
	f.host.Shutdown()
	cold := runtime.New(runtime.Config{Dir: t.TempDir(), Preferred: "dsh"}, &rpc.Driver{Kind: "dsh", Bin: driver.Bin, Env: driver.Env})
	defer cold.Shutdown()
	rows, _, _, err := cold.ListSessions(f.ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, raw := range rows {
		row := raw.(map[string]any)
		page, err := cold.SessionUpdates(f.ctx, row["sessionId"].(string), row["cwd"].(string))
		if err != nil {
			t.Fatal(err)
		}
		data, _ := json.Marshal(page.Updates)
		if strings.Contains(string(data), "import-local-question") && strings.Contains(string(data), "import-local-answer") {
			return
		}
		t.Logf("session updates: %.1000s", data)
	}
	t.Fatalf("missing import in cold history: %v", rows)
}
