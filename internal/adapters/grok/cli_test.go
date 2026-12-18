package grok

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
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func cliInput(dir, body string) protocol.ExtensionRequest {
	return protocol.ExtensionRequest{Target: capri.Target{SessionID: "current", Cwd: dir}, SessionCwd: dir, Body: json.RawMessage(body)}
}

func TestGrokCLIAdmission(t *testing.T) {
	d := &Driver{}
	for _, test := range []struct {
		run  protocol.ProviderHandler
		body string
	}{
		{d.cliAction(managePlugin), `{"action":"install","name":"--debug"}`},
		{d.cliAction(managePlugin), `{"action":"addSource","name":"local","ref":"--force"}`},
		{d.cliAction(manageSystem), `{"action":"clone","name":"local","directory":"--help"}`},
		{d.cliAction(inspectSystem), `{"action":"startWorker"}`},
		{d.cliAction(inspectSystem), `{"action":"billing"}`},
		{d.runBatch, `{"prompt":"hello","blocks":[{}]}`},
		{d.runBatch, `{"prompt":"hello","permission":"unknown"}`},
		{d.runBatch, `{"promptFile":"","blocks":[]}`},
	} {
		if _, err := test.run(t.Context(), cliInput(t.TempDir(), test.body)); !errors.Is(err, protocol.ErrInvalid) {
			t.Fatalf("%s: %v", test.body, err)
		}
	}
}

func TestGrokInstallCommands(t *testing.T) {
	// setup --json previews configuration without installing it. update only
	// supports JSON for a read-only check.
	for _, tc := range []struct {
		build buildCommand
		input cliRequest
		want  []string
	}{
		{manageSystem, cliRequest{Action: "setup"}, []string{"setup"}},
		{manageSystem, cliRequest{Action: "update"}, []string{"update"}},
		{manageSystem, cliRequest{Action: "update", Name: "0.1.150"}, []string{"update", "--version", "0.1.150"}},
		{inspectSystem, cliRequest{Action: "updates"}, []string{"update", "--check", "--json"}},
	} {
		if args := tc.build(tc.input, ""); !slices.Equal(args, tc.want) {
			t.Errorf("%s: got %q, want %q", tc.input.Action, args, tc.want)
		}
	}
}

func TestGrokServiceOwnership(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Unix fixture")
	}
	dir := t.TempDir()
	exe := filepath.Join(dir, "fixture")
	if err := os.WriteFile(exe, []byte(`#!/bin/sh
[ "$1" = worker ] || exit 1
[ "$2" = start ] || exit 1
[ "$3" = --worker-dir ] || exit 1
[ "$4" = "$EXPECTED_WORKSPACE" ] || exit 1
exec /bin/sleep 30
`), 0700); err != nil {
		t.Fatal(err)
	}
	d := &Driver{bin: exe, env: []string{"EXPECTED_WORKSPACE=" + dir}}
	t.Cleanup(d.Shutdown)
	request := cliInput(dir, `{"action":"startWorker","workerDir":"untrusted"}`)
	run := d.cliAction(manageSystem)
	if value, err := run(t.Context(), request); err != nil || value["result"].(map[string]any)["running"] != true {
		t.Fatal(value, err)
	}
	if _, err := run(t.Context(), request); !errors.Is(err, protocol.ErrBusy) {
		t.Fatalf("duplicate worker: %v", err)
	}
	d.Shutdown()
	if len(d.services.active) != 0 {
		t.Fatal("worker still running")
	}
	if _, err := run(t.Context(), request); !errors.Is(err, protocol.ErrBusy) {
		t.Fatalf("start after shutdown: %v", err)
	}
}

func writeNativeFixture(t *testing.T, path, data string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(data), 0700); err != nil {
		t.Fatal(err)
	}
}

func nativeGrokExecutable(t *testing.T, dir, modelURL string) string {
	t.Helper()
	bin := os.Getenv("CAPRI_TEST_GROK_BIN")
	if bin == "" {
		t.Skip("set CAPRI_TEST_GROK_BIN to the Grok executable")
	}
	if !filepath.IsAbs(bin) {
		t.Fatal("expected absolute CLI path")
	}
	exe := filepath.Join(dir, "grok-offline")
	writeNativeFixture(t, exe, `#!/bin/sh
cd "$TEST_DIR" || exit 1
exec /usr/bin/env -i PATH=/usr/bin:/bin HOME="$TEST_DIR" GROK_HOME="$TEST_DIR/.grok" XDG_CONFIG_HOME="$TEST_DIR" XDG_DATA_HOME="$TEST_DIR" XDG_CACHE_HOME="$TEST_DIR" XAI_API_KEY=fixture DO_NOT_TRACK=1 HTTP_PROXY=http://127.0.0.1:1 HTTPS_PROXY=http://127.0.0.1:1 NO_PROXY=127.0.0.1 "$CAPRI_TEST_GROK_BIN" "$@"
`)
	writeNativeFixture(t, filepath.Join(dir, ".grok", "config.toml"), `[models]
default="offline"
[model.offline]
model="offline"
base_url="`+modelURL+`/v1"
api_backend="chat_completions"
api_key="fixture"
context_window=64000
max_retries=0
`)
	return exe
}

func TestGrokNativeCLI(t *testing.T) {
	var received atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		input, _ := io.ReadAll(r.Body)
		if strings.Contains(string(input), "--local-prompt") && strings.Contains(string(input), "fixture-rule") {
			received.Store(true)
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, `data: {"id":"fixture","object":"chat.completion.chunk","created":1700000000,"model":"offline","choices":[{"index":0,"delta":{"role":"assistant","content":"local-batch"},"finish_reason":null}]}`+"\n\n")
		fmt.Fprint(w, `data: {"id":"fixture","object":"chat.completion.chunk","created":1700000000,"model":"offline","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`+"\n\ndata: [DONE]\n\n")
	}))
	defer server.Close()
	dir := t.TempDir()
	exe := nativeGrokExecutable(t, dir, server.URL)
	d := &Driver{bin: exe, env: []string{"TEST_DIR=" + dir}}
	ctx, cancel := context.WithTimeout(t.Context(), 35*time.Second)
	defer cancel()
	run := func(fn protocol.ProviderHandler, body string) any {
		t.Helper()
		value, err := fn(ctx, cliInput(dir, body))
		if err != nil {
			t.Fatalf("%s: %v", body, err)
		}
		return value["result"]
	}
	result := run(d.runBatch, `{"prompt":"--local-prompt","model":"offline","format":"json","turns":1,"rules":"fixture-rule","noWeb":true,"noMemory":true,"noSubagents":true,"deny":["bash"],"permission":"default"}`).(map[string]any)
	if !received.Load() || result["result"] != "local-batch" || result["sessionId"] == "" || result["stopReason"] != "end_turn" {
		t.Fatal("bad native batch", result)
	}
	plugin := filepath.Join(dir, "fixture")
	writeNativeFixture(t, filepath.Join(plugin, ".grok-plugin", "plugin.json"), `{"name":"capri-local","version":"1.0.0","description":"Local fixture"}`)
	inspect, manage := d.cliAction(inspectPlugin), d.cliAction(managePlugin)
	run(inspect, fmt.Sprintf(`{"action":"validate","name":%q}`, plugin))
	run(manage, fmt.Sprintf(`{"action":"install","name":%q}`, plugin))
	details := run(inspect, `{"action":"details","name":"capri-local"}`).(string)
	if !strings.Contains(details, "capri-local") || !strings.Contains(details, "1.0.0") {
		t.Fatal(details)
	}
	for _, action := range []string{"disable", "enable", "uninstall"} {
		run(manage, fmt.Sprintf(`{"action":%q,"name":"capri-local"}`, action))
	}
	if _, err := inspect(ctx, cliInput(dir, `{"action":"details","name":"capri-local"}`)); err == nil {
		t.Fatal("uninstall left the plugin registered")
	}
}
