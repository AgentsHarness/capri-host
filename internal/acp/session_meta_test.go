package acp

import (
	"context"
	"encoding/json"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

// metaReadyBridge is readyBridge with an isolated last-session file (the
// shared readyBridge would persist to the developer's home dir when a
// session becomes active — rememberSessionLocked writes on create/load).
func metaReadyBridge(t *testing.T) (*Bridge, *recordingStdin) {
	t.Helper()
	b := NewBridge(GrokConfig{
		Bin:             "/nonexistent/grok",
		LastSessionFile: filepath.Join(t.TempDir(), "last-session.json"),
	})
	b.mu.Lock()
	defer b.mu.Unlock()
	b.ready = true
	b.sessions["s1"] = &SessionState{SessionID: "s1", Cwd: "/ws"}
	b.activeSessionID = "s1"
	w := &recordingStdin{}
	b.stdin = w
	return b, w
}

// runResolved runs fn (which blocks on a pending RPC) off the test
// goroutine and resolves the request it writes — the ext_methods_test
// pattern (resolveNext calls t.Fatal, so it must stay on the test
// goroutine).
func runResolved(t *testing.T, b *Bridge, w *recordingStdin, result map[string]any, fn func() error) {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		done <- fn()
	}()
	resolveNext(t, b, w, result)
	if err := <-done; err != nil {
		t.Fatalf("bridge call: %v", err)
	}
}

// lastRequestParams decodes the last JSON-RPC request the bridge wrote.
func lastRequestParams(t *testing.T, w *recordingStdin) (method string, params map[string]any) {
	t.Helper()
	msg := w.last()
	if msg == nil {
		t.Fatal("bridge never wrote a request")
	}
	method, _ = msg["method"].(string)
	params, _ = msg["params"].(map[string]any)
	if params == nil {
		t.Fatalf("request %s has no params object: %v", method, msg)
	}
	return method, params
}

func TestResumePermissionSnapshot(t *testing.T) {
	b, w := metaReadyBridge(t)
	ctx := context.Background()
	var result map[string]any
	plan := map[string]any{"currentModeId": "plan"}
	runResolved(t, b, w, map[string]any{"modes": plan}, func() error {
		var err error
		result, err = b.ResumeSession(ctx, "s1", "/ws", map[string]any{"yoloMode": true, "autoMode": false})
		return err
	})
	want := map[string]any{"currentModeId": "plan", "plan": true, "permission": "always-approve", "yoloMode": true, "autoMode": false}
	if !reflect.DeepEqual(result["modes"], want) || !reflect.DeepEqual(b.Snapshot().Modes, want) {
		t.Fatalf("resume = %v, snapshot = %v, want %v", result["modes"], b.Snapshot().Modes, want)
	}
	b.mu.Lock()
	b.sessions["s1"].Busy = true
	b.mu.Unlock()
	focus := func() any {
		t.Helper()
		r, err := b.ResumeSession(ctx, "s1", "/ws", map[string]any{"autoMode": true})
		if err != nil {
			t.Fatal(err)
		}
		return r["modes"]
	}
	if got := focus(); !reflect.DeepEqual(got, want) {
		t.Fatalf("busy focus applied an ignored seed: %v", got)
	}
	b.recordPermissionMode("ask")
	want["yoloMode"] = false
	want["permission"] = "normal"
	if got := focus(); !reflect.DeepEqual(got, want) {
		t.Fatalf("busy focus lost the live change: %v", got)
	}
	if len(plan) != 1 {
		t.Fatalf("mutated native modes: %v", plan)
	}
}

func TestResumePermissionAfterLiveChangeAndUnload(t *testing.T) {
	b, w := metaReadyBridge(t)
	done := make(chan callResult, 1)
	go func() {
		res, err := b.ResumeSession(context.Background(), "s1", "/ws", map[string]any{"yoloMode": true})
		done <- callResult{res["modes"], err}
	}()
	deadline := time.Now().Add(5 * time.Second)
	for w.last() == nil {
		if time.Now().After(deadline) {
			t.Fatal("resume request never arrived")
		}
		time.Sleep(time.Millisecond)
	}
	b.recordPermissionMode("auto")
	resolveNext(t, b, w, map[string]any{})
	result := <-done
	if result.err != nil || !reflect.DeepEqual(result.res, map[string]any{"plan": false, "permission": "auto", "yoloMode": false, "autoMode": true}) {
		t.Fatalf("late resume overwrote live permission: %+v", result)
	}
	b.mu.Lock()
	b.markUnloadedLocked("s1")
	b.mu.Unlock()
	runResolved(t, b, w, map[string]any{}, func() error {
		_, err := b.LoadSession(context.Background(), "s1", "/ws")
		return err
	})
	if got := b.Snapshot().Modes; got != nil {
		t.Fatalf("cold load inherited a previous actor's permission: %v", got)
	}
}

func TestCreateSessionForwardsMeta(t *testing.T) {
	b, w := metaReadyBridge(t)
	ctx := context.Background()

	runResolved(t, b, w, map[string]any{"sessionId": "s2"}, func() error {
		return b.NewSession(ctx, SessionConfig{
			Cwd: "/ws",
			Meta: map[string]any{
				"yoloMode": true,
				"autoMode": false,
			},
		})
	})

	method, params := lastRequestParams(t, w)
	if method != "session/new" {
		t.Fatalf("method = %q, want session/new", method)
	}
	meta, ok := params["_meta"].(map[string]any)
	if !ok {
		t.Fatalf("params has no _meta: %v", params)
	}
	// seeds 原样透传；回显开关是本端无条件加的（clientUserMessageEcho）。
	if !reflect.DeepEqual(meta, map[string]any{
		"yoloMode": true, "autoMode": false, "clientUserMessageEcho": true,
	}) {
		t.Errorf("_meta = %v, want yoloMode:true autoMode:false + echo", meta)
	}
}

// 没有客户端 seeds 时 `_meta` 仍要带会话级回显开关（见 clientUserMessageEchoMeta）：
// 缺了它 agent 只落盘不活推 user_message_chunk（正文 + 附图），实时看不见图。
func TestCreateSessionSendsEchoMetaWithoutSeeds(t *testing.T) {
	b, w := metaReadyBridge(t)
	ctx := context.Background()

	runResolved(t, b, w, map[string]any{"sessionId": "s2"}, func() error {
		return b.NewSession(ctx, SessionConfig{Cwd: "/ws"})
	})

	_, params := lastRequestParams(t, w)
	meta, ok := params["_meta"].(map[string]any)
	if !ok {
		t.Fatalf("params must carry _meta (echo switch): %v", params)
	}
	if !reflect.DeepEqual(meta, map[string]any{"clientUserMessageEcho": true}) {
		t.Errorf("_meta = %v, want {clientUserMessageEcho:true}", meta)
	}
	want := map[string]any{
		"cwd":                   "/ws",
		"additionalDirectories": []any{},
		"mcpServers":            []any{},
		"_meta":                 map[string]any{"clientUserMessageEcho": true},
	}
	if !reflect.DeepEqual(params, want) {
		t.Errorf("params = %v, want %v", params, want)
	}
}

// TestCreateSessionNormalizesCwdTrailingSlash — 新建会话时 cwd 必须去掉
// 尾部斜杠("/ws/" → "/ws"):带斜杠的 cwd 会让 grok 把同一工作区存进
// 两个不同的编码会话目录(如 …/capri-host 与 …/capri-host%2F),导致
// session/list 按工作区过滤时新旧会话互相看不到。
func TestCreateSessionNormalizesCwdTrailingSlash(t *testing.T) {
	b, w := metaReadyBridge(t)
	ctx := context.Background()

	runResolved(t, b, w, map[string]any{"sessionId": "s2"}, func() error {
		return b.NewSession(ctx, SessionConfig{Cwd: "/ws/"})
	})

	method, params := lastRequestParams(t, w)
	if method != "session/new" {
		t.Fatalf("method = %q, want session/new", method)
	}
	if cwd, _ := params["cwd"].(string); cwd != "/ws" {
		t.Errorf(`params["cwd"] = %q, want "/ws" (trailing slash stripped)`, cwd)
	}
	// The roster must record the normalized cwd so ready events / status
	// snapshots don't leak the trailing slash back to clients.
	if st := b.SessionStateOf("s2"); st == nil || st.Cwd != "/ws" {
		t.Errorf("roster Cwd = %v, want /ws", st)
	}
}

// TestCreateSessionKeepsRootSlash — 根目录 "/" 不能被 trim 成空串。
func TestCreateSessionKeepsRootSlash(t *testing.T) {
	b, w := metaReadyBridge(t)
	ctx := context.Background()

	runResolved(t, b, w, map[string]any{"sessionId": "s2"}, func() error {
		return b.NewSession(ctx, SessionConfig{Cwd: "/"})
	})

	_, params := lastRequestParams(t, w)
	if cwd, _ := params["cwd"].(string); cwd != "/" {
		t.Errorf(`params["cwd"] = %q, want "/" (root slash preserved)`, cwd)
	}
}

func TestLoadSessionForwardsMeta(t *testing.T) {
	b, w := metaReadyBridge(t)
	ctx := context.Background()

	runResolved(t, b, w, map[string]any{
		"sessionId": "hist-1",
		"modes":     map[string]any{"currentModeId": "auto"},
	}, func() error {
		_, err := b.LoadSession(ctx, "hist-1", "/ws", map[string]any{
			"yoloMode": false,
			"autoMode": true,
		})
		return err
	})

	method, params := lastRequestParams(t, w)
	if method != "session/load" {
		t.Fatalf("method = %q, want session/load", method)
	}
	meta, ok := params["_meta"].(map[string]any)
	if !ok {
		t.Fatalf("params has no _meta: %v", params)
	}
	// load 出来的会话同样要带回显开关（否则实时看不到用户附图）。
	if !reflect.DeepEqual(meta, map[string]any{
		"yoloMode": false, "autoMode": true, "clientUserMessageEcho": true,
	}) {
		t.Errorf("_meta = %v, want yoloMode:false autoMode:true + echo", meta)
	}
}

// 同 session/new：没有调用方 meta 时也要带 clientUserMessageEcho。
func TestLoadSessionSendsEchoMetaWithoutMeta(t *testing.T) {
	b, w := metaReadyBridge(t)
	ctx := context.Background()

	runResolved(t, b, w, map[string]any{"sessionId": "hist-1"}, func() error {
		_, err := b.LoadSession(ctx, "hist-1", "/ws")
		return err
	})

	_, params := lastRequestParams(t, w)
	meta, ok := params["_meta"].(map[string]any)
	if !ok {
		t.Fatalf("params must carry _meta (echo switch): %v", params)
	}
	if !reflect.DeepEqual(meta, map[string]any{"clientUserMessageEcho": true}) {
		t.Errorf("_meta = %v, want {clientUserMessageEcho:true}", meta)
	}
	want := map[string]any{
		"sessionId":  "hist-1",
		"cwd":        "/ws",
		"mcpServers": []any{},
		"_meta":      map[string]any{"clientUserMessageEcho": true},
	}
	if !reflect.DeepEqual(params, want) {
		t.Errorf("params = %v, want %v", params, want)
	}
}

// The busy focus-only path never calls session/load, so meta is ignored
// and no request hits the wire.
func TestLoadSessionBusyFocusOnlyIgnoresMeta(t *testing.T) {
	b, w := metaReadyBridge(t)
	ctx := context.Background()

	b.mu.Lock()
	b.sessions["s1"].Busy = true
	b.mu.Unlock()

	if _, err := b.LoadSession(ctx, "s1", "/ws", map[string]any{"yoloMode": true}); err != nil {
		t.Fatalf("LoadSession: %v", err)
	}
	if n := len(w.lines); n != 0 {
		var msgs []map[string]any
		for _, l := range w.lines {
			var m map[string]any
			_ = json.Unmarshal(l, &m)
			msgs = append(msgs, m)
		}
		t.Errorf("busy focus-only path must not write requests, got %d: %v", n, msgs)
	}
}

// agent session/load remaps a session's persisted model id to a current
// catalog key (e.g. deepseek-v4-flash → deepseek-v4-flash-go) and answers
// WITHOUT a reasoningEffort — the load must keep the session's last-known
// effort (user's choice) instead of letting the FE fall back to the mapped
// model's default (e.g. low).
func TestLoadSessionPreservesKnownEffortWhenResponseOmitsIt(t *testing.T) {
	b, w := metaReadyBridge(t)
	ctx := context.Background()

	b.mu.Lock()
	b.sessions["s1"].models = map[string]any{
		"currentModelId":  "deepseek-v4-flash",
		"reasoningEffort": "max",
		"availableModels": []any{
			map[string]any{
				"modelId": "deepseek-v4-flash-go",
				"name":    "DeepSeek V4 Flash Go",
				"_meta": map[string]any{
					"reasoningEffort": "low",
					"reasoningEfforts": []any{
						map[string]any{"id": "low", "value": "low"},
						map[string]any{"id": "high", "value": "high"},
						map[string]any{"id": "max", "value": "max"},
					},
				},
			},
		},
	}
	b.mu.Unlock()

	// Agent answers with the mapped catalog key and NO top-level effort.
	var resp map[string]any
	runResolved(t, b, w, map[string]any{
		"sessionId": "s1",
		"models": map[string]any{
			"currentModelId": "deepseek-v4-flash-go",
			"availableModels": []any{
				map[string]any{
					"modelId": "deepseek-v4-flash-go",
					"name":    "DeepSeek V4 Flash Go",
					"_meta": map[string]any{
						"reasoningEffort": "low",
						"reasoningEfforts": []any{
							map[string]any{"id": "low", "value": "low"},
							map[string]any{"id": "high", "value": "high"},
							map[string]any{"id": "max", "value": "max"},
						},
					},
				},
			},
		},
	}, func() error {
		var err error
		resp, err = b.LoadSession(ctx, "s1", "/ws")
		return err
	})

	models, _ := resp["models"].(map[string]any)
	if got, _ := models["reasoningEffort"].(string); got != "max" {
		t.Errorf("load response reasoningEffort = %q, want %q (preserved user choice)", got, "max")
	}
	if got, _ := models["currentModelId"].(string); got != "deepseek-v4-flash-go" {
		t.Errorf("load response currentModelId = %q, want deepseek-v4-flash-go", got)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if got, _ := b.sessions["s1"].models.(map[string]any)["reasoningEffort"].(string); got != "max" {
		t.Errorf("roster cache reasoningEffort = %q, want %q", got, "max")
	}
}

// An explicit reasoningEffort in the load response wins over the cached
// value (the agent did a real model/effort switch).
func TestLoadSessionKeepsExplicitResponseEffort(t *testing.T) {
	b, w := metaReadyBridge(t)
	ctx := context.Background()

	b.mu.Lock()
	b.sessions["s1"].models = map[string]any{
		"currentModelId":  "deepseek-v4-flash",
		"reasoningEffort": "max",
	}
	b.mu.Unlock()

	var resp map[string]any
	runResolved(t, b, w, map[string]any{
		"sessionId": "s1",
		"models": map[string]any{
			"currentModelId":  "deepseek-v4-pro",
			"reasoningEffort": "high",
		},
	}, func() error {
		var err error
		resp, err = b.LoadSession(ctx, "s1", "/ws")
		return err
	})
	models, _ := resp["models"].(map[string]any)
	if got, _ := models["reasoningEffort"].(string); got != "high" {
		t.Errorf("load response reasoningEffort = %q, want %q (explicit wins)", got, "high")
	}
}

// Same preservation rule on session/resume.
func TestResumeSessionPreservesKnownEffortWhenResponseOmitsIt(t *testing.T) {
	b, w := metaReadyBridge(t)
	ctx := context.Background()

	b.mu.Lock()
	b.sessions["s1"].models = map[string]any{
		"currentModelId":  "deepseek-v4-flash",
		"reasoningEffort": "max",
	}
	b.mu.Unlock()

	var resp map[string]any
	runResolved(t, b, w, map[string]any{
		"sessionId": "s1",
		"models": map[string]any{
			"currentModelId": "deepseek-v4-flash-go",
		},
	}, func() error {
		var err error
		resp, err = b.ResumeSession(ctx, "s1", "/ws")
		return err
	})
	models, _ := resp["models"].(map[string]any)
	if got, _ := models["reasoningEffort"].(string); got != "max" {
		t.Errorf("resume response reasoningEffort = %q, want %q (preserved user choice)", got, "max")
	}
}

// ── 响应 `_meta` 透传（session/new | session/load | session/resume）────

// nextEvent drains the subscriber channel until an event of the wanted
// type arrives (broadcasts happen synchronously, but busy/ready may race).
func nextEvent(t *testing.T, sub chan Event, typ string) Event {
	t.Helper()
	deadline := time.After(2 * time.Second)
	for {
		select {
		case ev := <-sub:
			if ev["type"] == typ {
				return ev
			}
		case <-deadline:
			t.Fatalf("no %s event broadcast", typ)
		}
	}
}

// The owner can inspect native metadata over HTTP. Activation events expose
// only the same public session view used on reconnect.
func checkPublicReady(t *testing.T, ev Event) {
	t.Helper()
	for _, key := range []string{"sessionMeta", "authMeta", "agentInfo", "agentCapabilities"} {
		if _, found := ev[key]; found {
			t.Errorf("ready leaked %q", key)
		}
	}
}

func TestCreateSessionResponseMetaPassthrough(t *testing.T) {
	b, w := metaReadyBridge(t)
	ctx := context.Background()
	sub, unsub := b.Subscribe()
	defer unsub()

	runResolved(t, b, w, map[string]any{
		"sessionId": "s2",
		"_meta":     map[string]any{"turn_count": float64(3), "kind": "fresh"},
	}, func() error {
		return b.NewSession(ctx, SessionConfig{Cwd: "/ws"})
	})

	ev := nextEvent(t, sub, "ready")
	checkPublicReady(t, ev)
	snap := b.Snapshot()
	if !reflect.DeepEqual(snap.SessionMeta, map[string]any{"turn_count": float64(3), "kind": "fresh"}) {
		t.Errorf("Status.SessionMeta = %v, want {turn_count:3 kind:fresh}", snap.SessionMeta)
	}
}

func TestCreateSessionReadyOmitsMetaWhenAbsent(t *testing.T) {
	b, w := metaReadyBridge(t)
	ctx := context.Background()
	sub, unsub := b.Subscribe()
	defer unsub()

	runResolved(t, b, w, map[string]any{"sessionId": "s2"}, func() error {
		return b.NewSession(ctx, SessionConfig{Cwd: "/ws"})
	})

	ev := nextEvent(t, sub, "ready")
	if _, ok := ev["sessionMeta"]; ok {
		t.Errorf("ready event must not carry sessionMeta when the agent returned none: %v", ev)
	}
	if snap := b.Snapshot(); snap.SessionMeta != nil {
		t.Errorf("Status.SessionMeta = %v, want nil", snap.SessionMeta)
	}
}

// A cold session/load keeps its response metadata in the owner view.
func TestLoadSessionResponseMetaPassthrough(t *testing.T) {
	b, w := metaReadyBridge(t)
	ctx := context.Background()
	sub, unsub := b.Subscribe()
	defer unsub()

	runResolved(t, b, w, map[string]any{
		"sessionId": "hist-1",
		"_meta":     map[string]any{"kind": "restored"},
	}, func() error {
		_, err := b.LoadSession(ctx, "hist-1", "/ws")
		return err
	})

	ev := nextEvent(t, sub, "ready")
	checkPublicReady(t, ev)
	if snap := b.Snapshot(); !reflect.DeepEqual(snap.SessionMeta, map[string]any{"kind": "restored"}) {
		t.Errorf("Status.SessionMeta = %v, want {kind:restored}", snap.SessionMeta)
	}
}

// The busy focus-only path also keeps stored metadata in the owner view.
func TestLoadSessionFocusOnlyKeepsStoredMetaPrivate(t *testing.T) {
	b, _ := metaReadyBridge(t)
	ctx := context.Background()
	sub, unsub := b.Subscribe()
	defer unsub()

	b.mu.Lock()
	b.sessions["s1"].Busy = true
	b.sessions["s1"].sessionMeta = map[string]any{"kind": "restored"}
	b.mu.Unlock()

	if _, err := b.LoadSession(ctx, "s1", "/ws"); err != nil {
		t.Fatalf("LoadSession: %v", err)
	}
	ev := nextEvent(t, sub, "ready")
	checkPublicReady(t, ev)
	if !reflect.DeepEqual(b.Snapshot().SessionMeta, map[string]any{"kind": "restored"}) {
		t.Fatal("lost stored session metadata")
	}
}

// A cold session/resume keeps its response metadata in the owner view.
func TestResumeSessionResponseMetaPassthrough(t *testing.T) {
	b, w := metaReadyBridge(t)
	ctx := context.Background()
	sub, unsub := b.Subscribe()
	defer unsub()

	runResolved(t, b, w, map[string]any{
		"sessionId": "paused-1",
		"_meta":     map[string]any{"kind": "resumed"},
	}, func() error {
		_, err := b.ResumeSession(ctx, "paused-1", "/ws")
		return err
	})

	ev := nextEvent(t, sub, "ready")
	checkPublicReady(t, ev)
	if snap := b.Snapshot(); !reflect.DeepEqual(snap.SessionMeta, map[string]any{"kind": "resumed"}) {
		t.Errorf("Status.SessionMeta = %v, want {kind:resumed}", snap.SessionMeta)
	}
}

// ── authenticate 响应 `_meta`（AuthMeta）─────────────────────────────

// The authenticate response `_meta` is stored on the bridge and exposed
// via Status.AuthMeta.
func TestAuthenticateStoresAuthMeta(t *testing.T) {
	b, w := readyBridge()
	ctx := context.Background()

	runResolved(t, b, w, map[string]any{
		"_meta": map[string]any{"email": "a@b.c", "subscription_tier": "pro"},
	}, func() error {
		return b.authenticate(ctx, map[string]any{
			"authMethods": []any{map[string]any{"id": "cached_token"}},
		})
	})

	want := map[string]any{"email": "a@b.c", "subscription_tier": "pro"}
	if !reflect.DeepEqual(b.authMeta, want) {
		t.Errorf("authMeta = %v, want %v", b.authMeta, want)
	}
	if snap := b.Snapshot(); !reflect.DeepEqual(snap.AuthMeta, want) {
		t.Errorf("Status.AuthMeta = %v, want %v", snap.AuthMeta, want)
	}
}

func TestAuthenticateAuthMetaNilWhenAbsent(t *testing.T) {
	b, w := readyBridge()
	ctx := context.Background()

	runResolved(t, b, w, map[string]any{}, func() error {
		return b.authenticate(ctx, map[string]any{
			"authMethods": []any{map[string]any{"id": "cached_token"}},
		})
	})

	if b.authMeta != nil {
		t.Errorf("authMeta = %v, want nil", b.authMeta)
	}
	if snap := b.Snapshot(); snap.AuthMeta != nil {
		t.Errorf("Status.AuthMeta = %v, want nil", snap.AuthMeta)
	}
}

func TestReadyEventProjectsAgentDisplayAndInitialModels(t *testing.T) {
	b, w := metaReadyBridge(t)
	ctx := context.Background()
	sub, unsub := b.Subscribe()
	defer unsub()

	b.mu.Lock()
	b.authMeta = map[string]any{"email": "a@b.c", "show_resolved_model": false}
	b.agentInfo = map[string]any{"_meta": map[string]any{"agentVersion": "0.5", "modelState": map[string]any{
		"current": "device", "available_models": []any{}, "currentReasoningEffort": "high", "secret": true,
	}}}
	b.mu.Unlock()

	runResolved(t, b, w, map[string]any{"sessionId": "s2"}, func() error {
		return b.NewSession(ctx, SessionConfig{Cwd: "/ws"})
	})

	ev := nextEvent(t, sub, "ready")
	checkPublicReady(t, ev)
	snap := b.Snapshot()
	if !reflect.DeepEqual(ev["agentDisplay"], snap.AgentDisplay) || snap.AgentDisplay == nil || snap.AgentDisplay.Version != "0.5" || snap.AgentDisplay.ShowResolvedModel == nil || *snap.AgentDisplay.ShowResolvedModel {
		t.Fatal(ev)
	}
	want := map[string]any{"currentModelId": "device", "availableModels": []any{}, "reasoningEffort": "high"}
	if !reflect.DeepEqual(ev["models"], want) || !reflect.DeepEqual(snap.Models, want) {
		t.Fatal(ev, snap.Models)
	}
	b.mu.Lock()
	b.sessions["s2"].models = map[string]any{"currentModelId": "local"}
	b.mu.Unlock()
	if !reflect.DeepEqual(b.Snapshot().Models, map[string]any{"currentModelId": "local"}) {
		t.Fatal("initial catalog replaced session models")
	}
}

// Without authMeta the ready event must not carry an authMeta key.
func TestReadyEventOmitsAuthMetaWhenAbsent(t *testing.T) {
	b, w := metaReadyBridge(t)
	ctx := context.Background()
	sub, unsub := b.Subscribe()
	defer unsub()

	runResolved(t, b, w, map[string]any{"sessionId": "s2"}, func() error {
		return b.NewSession(ctx, SessionConfig{Cwd: "/ws"})
	})

	ev := nextEvent(t, sub, "ready")
	if _, ok := ev["authMeta"]; ok {
		t.Errorf("ready event must not carry authMeta when absent: %v", ev)
	}
}
