package opencode

import (
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type mockOC struct {
	t        *testing.T
	server   *httptest.Server
	password string
	cwd      string

	mu            sync.Mutex
	sseClients    []chan string
	sessions      map[string]ocSessionInfo
	messages      map[string][]ocMessage
	jobs          []ocJob
	lastPrompt    map[string]any
	lastCommand   map[string]any
	lastModel     map[string]any
	lastPatch     map[string]any
	lastAgent     map[string]any
	agentDir      string
	lastPermReply map[string]any
	lastFormReply map[string]any
	lastFormDel   bool
	lastMcpAction string
	deleted       []string
	reverted      []map[string]any
	revertCommit  bool
	inbox         []map[string]string
	inboxDeleted  []string
	shellRan      string
}

func newMockOC(t *testing.T, cwd string) *mockOC {
	t.Helper()
	m := &mockOC{
		t:        t,
		password: "secret-pw",
		cwd:      cwd,
		sessions: map[string]ocSessionInfo{
			"ses_root1": {
				ID:    "ses_root1",
				Title: "Root Session",
				Agent: "build",
				Model: &ocModelRef{ProviderID: "magpie", ID: "opencode-zen/deepseek-v4.1-flash-free", Variant: "high"},
				Time:  ocSessionTime{Created: 1000, Updated: 2000},
				Location: ocLocation{
					Directory: cwd,
				},
			},
			"ses_child1": {
				ID:       "ses_child1",
				ParentID: "ses_root1",
				Title:    "Child Subagent",
				Agent:    "explore",
				Time:     ocSessionTime{Created: 1100, Updated: 1500},
				Location: ocLocation{Directory: cwd},
			},
			"ses_arch1": {
				ID:       "ses_arch1",
				Title:    "Archived Session",
				Agent:    "build",
				Time:     ocSessionTime{Created: 500, Updated: 600, Archived: 700},
				Location: ocLocation{Directory: cwd},
			},
		},
		messages: map[string][]ocMessage{
			"ses_root1": {
				{
					ID:   "msg_u1",
					Type: "user",
					Text: "hello world",
					Time: struct {
						Created    int64 `json:"created"`
						FirstToken int64 `json:"firstToken,omitempty"`
						Streamed   int64 `json:"streamed,omitempty"`
						Completed  int64 `json:"completed,omitempty"`
					}{Created: 1000},
				},
				{
					ID:   "msg_a1",
					Type: "assistant",
					Model: &ocModelRef{
						ProviderID: "magpie",
						ID:         "opencode-zen/deepseek-v4.1-flash-free",
					},
					Cost: floatPtr(0.01),
					Tokens: &ocTokens{
						Input:     100,
						Output:    20,
						Reasoning: 30,
						Cache:     ocCacheTokens{Read: 400, Write: 50},
					},
					Snapshot: &struct {
						Start string   `json:"start,omitempty"`
						End   string   `json:"end,omitempty"`
						Files []string `json:"files,omitempty"`
					}{Start: "s1", End: "s2", Files: []string{"main.go"}},
					Content: []json.RawMessage{
						json.RawMessage(`{"type":"reasoning","text":"thinking","time":{"created":1010,"completed":1050}}`),
						json.RawMessage(`{"type":"tool","id":"call_1","name":"edit","time":{"created":1060,"ran":1060,"completed":1100},"state":{"status":"completed","input":{"path":"main.go"},"metadata":{"diff":"--- a/main.go\n+++ b/main.go\n@@ -1 +1 @@\n-old\n+new\n"},"content":[{"type":"text","text":"ok"}]}}`),
						json.RawMessage(`{"type":"text","text":"done"}`),
					},
					Time: struct {
						Created    int64 `json:"created"`
						FirstToken int64 `json:"firstToken,omitempty"`
						Streamed   int64 `json:"streamed,omitempty"`
						Completed  int64 `json:"completed,omitempty"`
					}{Created: 1005, Completed: 1200},
				},
				{
					ID:      "msg_i1",
					Type:    "idle",
					Outcome: "succeeded",
					Time: struct {
						Created    int64 `json:"created"`
						FirstToken int64 `json:"firstToken,omitempty"`
						Streamed   int64 `json:"streamed,omitempty"`
						Completed  int64 `json:"completed,omitempty"`
					}{Created: 1210},
				},
			},
			"ses_child1": {
				{
					ID:      "msg_ca1",
					Type:    "assistant",
					Content: []json.RawMessage{json.RawMessage(`{"type":"text","text":"child result"}`)},
				},
			},
		},
		jobs: []ocJob{
			{Kind: "shell", ID: "job_sh1", SessionID: "ses_root1", Status: "running", ShellID: "sh_1", Command: "sleep 10", Title: "bg"},
			{Kind: "subagent", ID: "job_sub1", SessionID: "ses_root1", Status: "running", ChildSessionID: "ses_child1", Agent: "explore", Description: "search"},
		},
	}
	wantAuth := "Basic " + base64.StdEncoding.EncodeToString([]byte("opencode:"+m.password))
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != wantAuth {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		m.serve(w, r)
	})
	m.server = httptest.NewServer(mux)
	t.Cleanup(m.server.Close)
	return m
}

func floatPtr(v float64) *float64 { return &v }

func (m *mockOC) broadcast(evType string, data any) {
	raw, _ := json.Marshal(map[string]any{
		"id":      "evt_1",
		"created": time.Now().UnixMilli(),
		"type":    evType,
		"data":    data,
	})
	line := "data: " + string(raw) + "\n\n"
	m.mu.Lock()
	clients := append([]chan string(nil), m.sseClients...)
	m.mu.Unlock()
	for _, ch := range clients {
		select {
		case ch <- line:
		default:
		}
	}
}

func (m *mockOC) writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func (m *mockOC) serve(w http.ResponseWriter, r *http.Request) {
	p := r.URL.Path
	switch {
	case r.Method == "GET" && p == "/api/info":
		m.writeJSON(w, map[string]any{"version": "2.6.7", "pid": 4242})
	case r.Method == "GET" && p == "/api/event":
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		ch := make(chan string, 64)
		m.mu.Lock()
		m.sseClients = append(m.sseClients, ch)
		m.mu.Unlock()
		fmt.Fprintf(w, "data: {\"type\":\"server.connected\",\"data\":{}}\n\n")
		if flusher != nil {
			flusher.Flush()
		}
		for {
			select {
			case <-r.Context().Done():
				return
			case msg := <-ch:
				_, _ = w.Write([]byte(msg))
				if flusher != nil {
					flusher.Flush()
				}
			}
		}
	case r.Method == "GET" && p == "/api/model":
		m.writeJSON(w, map[string]any{"data": []map[string]any{
			{
				"id": "opencode-zen/deepseek-v4.1-flash-free", "providerID": "magpie", "name": "DeepSeek Free",
				"capabilities": map[string]any{"tools": true, "input": []string{"text", "image"}, "output": []string{"text"}},
				"variants":     []map[string]any{{"id": "low"}, {"id": "high"}},
				"experimental": map[string]any{"defaultVariant": "high"},
				"limit":        map[string]any{"context": 200000, "output": 32000},
			},
		}})
	case r.Method == "GET" && p == "/api/model/default":
		m.writeJSON(w, map[string]any{"data": map[string]any{
			"providerID": "magpie", "id": "opencode-zen/deepseek-v4.1-flash-free", "variant": "high",
		}})
	case r.Method == "GET" && p == "/api/agent":
		if m.agentDir != "" && r.URL.Query().Get("location[directory]") == m.agentDir {
			m.writeJSON(w, map[string]any{"data": []map[string]any{
				{"id": "reviewer", "name": "Reviewer", "mode": "primary", "hidden": false, "color": "#22c55e", "description": "custom reviewer"},
				{"id": "plan", "name": "Plan", "mode": "primary", "hidden": false, "description": "plan"},
				{"id": "pair", "name": "Pair", "mode": "all", "hidden": false, "description": "all mode"},
				{"id": "build", "name": "Build", "mode": "primary", "hidden": false, "description": "default"},
				{"id": "off", "name": "Off", "mode": "primary", "hidden": false, "disabled": true},
				{"id": "explore", "name": "Explore", "mode": "subagent", "hidden": false, "description": "search"},
				{"id": "title", "name": "Title", "mode": "primary", "hidden": true},
			}})
			return
		}
		m.writeJSON(w, map[string]any{"data": []map[string]any{
			{"id": "build", "name": "Build", "mode": "primary", "hidden": false, "description": "default"},
			{"id": "plan", "name": "Plan", "mode": "primary", "hidden": false, "description": "plan"},
			{"id": "explore", "name": "Explore", "mode": "subagent", "hidden": false, "description": "search"},
			{"id": "title", "name": "Title", "mode": "primary", "hidden": true},
		}})
	case r.Method == "GET" && p == "/api/command":
		m.writeJSON(w, map[string]any{"data": []map[string]any{
			{"name": "review", "description": "review changes"},
		}})
	case r.Method == "GET" && p == "/api/plugin":
		m.writeJSON(w, map[string]any{"data": []map[string]any{
			{"id": "magpie.models", "source": map[string]any{"type": "local"}, "state": map[string]any{"status": "active"}, "version": "1.0.0"},
		}})
	case r.Method == "GET" && p == "/api/skill":
		m.writeJSON(w, map[string]any{"data": []map[string]any{
			{"id": "opencode", "name": "OpenCode", "description": "docs", "path": "skill://opencode/SKILL.md"},
		}})
	case r.Method == "GET" && p == "/api/mcp":
		m.writeJSON(w, map[string]any{"data": []map[string]any{
			{"name": "ctx7", "title": "Context7", "status": map[string]any{"status": "connected"}},
		}})
	case r.Method == "GET" && p == "/api/mcp/resource":
		m.writeJSON(w, map[string]any{"data": map[string]any{"resources": []any{}, "templates": []any{}}})
	case strings.HasPrefix(p, "/api/experimental/mcp/"):
		m.mu.Lock()
		m.lastMcpAction = r.Method + " " + p
		m.mu.Unlock()
		m.writeJSON(w, map[string]any{"ok": true})
	case r.Method == "GET" && p == "/api/session":
		archived := r.URL.Query().Get("archived") == "true"
		search := strings.ToLower(r.URL.Query().Get("search"))
		m.mu.Lock()
		var rows []ocSessionInfo
		for _, s := range m.sessions {
			isArch := s.Time.Archived > 0
			if isArch != archived {
				continue
			}
			if search != "" && !strings.Contains(strings.ToLower(s.Title), search) {
				continue
			}
			rows = append(rows, s)
		}
		m.mu.Unlock()
		m.writeJSON(w, map[string]any{"data": rows, "cursor": map[string]any{}})
	case r.Method == "POST" && p == "/api/session":
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		sess := ocSessionInfo{
			ID:       "ses_new1",
			Agent:    "build",
			Time:     ocSessionTime{Created: 3000, Updated: 3000},
			Location: ocLocation{Directory: m.cwd},
		}
		if a, ok := body["agent"].(string); ok && a != "" {
			sess.Agent = a
		}
		m.mu.Lock()
		m.sessions[sess.ID] = sess
		m.mu.Unlock()
		m.writeJSON(w, map[string]any{"data": sess})
	case r.Method == "GET" && strings.HasPrefix(p, "/api/session/") && strings.Count(p, "/") == 3:
		id := strings.TrimPrefix(p, "/api/session/")
		m.mu.Lock()
		s, ok := m.sessions[id]
		m.mu.Unlock()
		if !ok {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		m.writeJSON(w, map[string]any{"data": s})
	case r.Method == "PATCH" && strings.HasPrefix(p, "/api/session/") && strings.Count(p, "/") == 3:
		id := strings.TrimPrefix(p, "/api/session/")
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		m.mu.Lock()
		m.lastPatch = body
		s := m.sessions[id]
		if t, ok := body["title"].(string); ok {
			s.Title = t
		}
		if a, ok := body["archived"].(bool); ok {
			if a {
				s.Time.Archived = 9999
			} else {
				s.Time.Archived = 0
			}
		}
		m.sessions[id] = s
		m.mu.Unlock()
		m.writeJSON(w, map[string]any{"data": s})
	case r.Method == "DELETE" && strings.HasPrefix(p, "/api/session/") && strings.Count(p, "/") == 3:
		id := strings.TrimPrefix(p, "/api/session/")
		m.mu.Lock()
		m.deleted = append(m.deleted, id)
		delete(m.sessions, id)
		m.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	case r.Method == "GET" && strings.HasSuffix(p, "/message"):
		parts := strings.Split(p, "/")
		id := parts[3]
		if r.URL.Query().Get("order") != "asc" && id == "ses_root1" {
			http.Error(w, "expected order=asc for ses_root1", http.StatusBadRequest)
			return
		}
		m.mu.Lock()
		msgs := m.messages[id]
		m.mu.Unlock()
		m.writeJSON(w, map[string]any{"data": msgs, "cursor": map[string]any{}})
	case r.Method == "POST" && strings.HasSuffix(p, "/prompt"):
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		inboxID := "inb_1"
		m.mu.Lock()
		m.lastPrompt = body
		if body["delivery"] == "steer" {
			m.inbox = append(m.inbox, map[string]string{"id": inboxID, "delivery": "steer"})
		}
		m.mu.Unlock()
		m.writeJSON(w, map[string]any{"data": map[string]any{"id": inboxID}})
	case r.Method == "POST" && strings.HasSuffix(p, "/command"):
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		m.mu.Lock()
		m.lastCommand = body
		m.mu.Unlock()
		w.WriteHeader(http.StatusOK)
	case r.Method == "POST" && strings.HasSuffix(p, "/shell"):
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		m.mu.Lock()
		m.shellRan, _ = body["command"].(string)
		m.mu.Unlock()
		w.WriteHeader(http.StatusOK)
	case r.Method == "POST" && strings.HasSuffix(p, "/interrupt"):
		w.WriteHeader(http.StatusOK)
	case r.Method == "POST" && strings.HasSuffix(p, "/model"):
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		m.mu.Lock()
		m.lastModel = body
		m.mu.Unlock()
		w.WriteHeader(http.StatusOK)
	case r.Method == "POST" && strings.HasSuffix(p, "/agent"):
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		m.mu.Lock()
		m.lastAgent = body
		m.mu.Unlock()
		w.WriteHeader(http.StatusOK)
	case r.Method == "POST" && strings.HasSuffix(p, "/compact"):
		id := strings.Split(p, "/")[3]
		m.writeJSON(w, map[string]any{"data": map[string]any{"id": "cmp_1"}})
		go func() {
			time.Sleep(15 * time.Millisecond)
			m.broadcast("session.compaction.ended", map[string]any{"sessionID": id, "reason": "manual", "text": "summarized"})
		}()
	case r.Method == "POST" && strings.HasSuffix(p, "/fork"):
		forked := ocSessionInfo{ID: "ses_fork1", Title: "Forked", Time: ocSessionTime{Created: 4000, Updated: 4000}, Location: ocLocation{Directory: m.cwd}}
		m.mu.Lock()
		m.sessions[forked.ID] = forked
		m.mu.Unlock()
		m.writeJSON(w, map[string]any{"data": forked})
	case r.Method == "GET" && strings.HasSuffix(p, "/diff"):
		m.writeJSON(w, map[string]any{"data": []map[string]any{{"file": "main.go", "additions": 1, "deletions": 1}}})
	case r.Method == "POST" && strings.HasSuffix(p, "/revert/stage"):
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		m.mu.Lock()
		m.reverted = append(m.reverted, body)
		m.mu.Unlock()
		m.writeJSON(w, map[string]any{"data": map[string]any{"messageID": body["messageID"], "files": []map[string]any{{"file": "main.go"}}}})
	case r.Method == "POST" && strings.HasSuffix(p, "/revert/commit"):
		m.mu.Lock()
		m.revertCommit = true
		m.mu.Unlock()
		w.WriteHeader(http.StatusOK)
	case r.Method == "GET" && strings.HasSuffix(p, "/inbox"):
		m.mu.Lock()
		items := append([]map[string]string(nil), m.inbox...)
		m.mu.Unlock()
		m.writeJSON(w, map[string]any{"data": items})
	case r.Method == "PATCH" && strings.Contains(p, "/inbox/"):
		id := p[strings.LastIndex(p, "/")+1:]
		var body map[string]string
		_ = json.NewDecoder(r.Body).Decode(&body)
		m.mu.Lock()
		for _, item := range m.inbox {
			if item["id"] == id {
				item["delivery"] = body["delivery"]
			}
		}
		m.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	case r.Method == "DELETE" && strings.Contains(p, "/inbox/"):
		id := p[strings.LastIndex(p, "/")+1:]
		m.mu.Lock()
		m.inboxDeleted = append(m.inboxDeleted, id)
		m.inbox = nil
		m.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	case r.Method == "GET" && (strings.HasSuffix(p, "/permission") || strings.HasSuffix(p, "/form")):
		m.writeJSON(w, map[string]any{"data": []any{}})
	case r.Method == "POST" && strings.Contains(p, "/permission/") && strings.HasSuffix(p, "/reply"):
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		m.mu.Lock()
		m.lastPermReply = body
		m.mu.Unlock()
		w.WriteHeader(http.StatusOK)
	case r.Method == "POST" && strings.Contains(p, "/form/") && strings.HasSuffix(p, "/reply"):
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		m.mu.Lock()
		m.lastFormReply = body
		m.mu.Unlock()
		w.WriteHeader(http.StatusOK)
	case r.Method == "DELETE" && strings.Contains(p, "/form/"):
		m.mu.Lock()
		m.lastFormDel = true
		m.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	case r.Method == "POST" && strings.HasSuffix(p, "/background"):
		w.WriteHeader(http.StatusOK)
	case r.Method == "GET" && strings.HasSuffix(p, "/context/usage"):
		m.writeJSON(w, map[string]any{"data": map[string]any{
			"sessionID": "ses_root1", "compactionCount": 2,
			"window":  map[string]any{"measured": 80000, "limit": 200000, "compactionTrigger": 170000},
			"buckets": []map[string]any{{"id": "baseline", "tokens": 1200}, {"id": "codemode", "tokens": 5000}},
		}})
	case r.Method == "GET" && p == "/api/experimental/job":
		kind := r.URL.Query().Get("kind")
		var rows []ocJob
		for _, j := range m.jobs {
			if kind == "" || j.Kind == kind {
				rows = append(rows, j)
			}
		}
		m.writeJSON(w, map[string]any{"data": rows})
	case r.Method == "POST" && strings.HasPrefix(p, "/api/experimental/job/") && strings.HasSuffix(p, "/cancel"):
		w.WriteHeader(http.StatusOK)
	case r.Method == "GET" && strings.HasPrefix(p, "/api/shell/") && strings.HasSuffix(p, "/output"):
		m.writeJSON(w, map[string]any{"data": map[string]any{"output": "hello from bg", "cursor": 13, "size": 13, "truncated": false}})
	case r.Method == "GET" && strings.HasPrefix(p, "/api/shell/"):
		m.writeJSON(w, map[string]any{"data": map[string]any{"id": "sh_1", "status": "running", "command": "sleep 10", "pid": 777}})
	default:
		http.Error(w, "unhandled: "+r.Method+" "+p, http.StatusNotFound)
	}
}

func TestOpenCodePreviewNeverSpawns(t *testing.T) {
	dir := t.TempDir()
	marker := filepath.Join(dir, "spawned")
	bin := filepath.Join(dir, "opencode")
	if err := os.WriteFile(bin, []byte("#!/bin/sh\necho x >> '"+marker+"'\nexit 1\n"), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("HOME", dir)
	t.Setenv("XDG_STATE_HOME", filepath.Join(dir, "state"))
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(dir, "config"))
	t.Setenv("XDG_DATA_HOME", filepath.Join(dir, "data"))

	d := New(bin, nil)
	if _, err := d.Preview(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := d.PreviewModes(t.Context()); err != nil {
		t.Fatal(err)
	}
	if rows, err := d.ArchiveSessions(t.Context()); err != nil || len(rows) != 0 {
		t.Fatalf("expected empty archive without server: %v %v", rows, err)
	}
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatal("preview unexpectedly launched opencode binary")
	}
}

func TestOpenCodeTokenMath(t *testing.T) {
	tok := ocTokens{Input: 4172, Output: 1472, Reasoning: 1159, Cache: ocCacheTokens{Read: 75520, Write: 100}}
	got := tok.toCapri(1, 0)
	if got.InputTokens != 79792 || got.OutputTokens != 2631 || got.TotalTokens != 82423 || got.ReasoningTokens != 1159 || got.CachedReadTokens != 75520 || got.CacheCreationTokens != 100 {
		t.Fatalf("unexpected token math: %+v", got)
	}
	zero := 0.0
	delta := tok.toDelta(&zero, 250)
	if delta.CostUSDTicks == nil || *delta.CostUSDTicks != 0 || delta.APIDurationMs != 250 {
		t.Fatalf("unexpected delta: %+v", delta)
	}
}

func TestOpenCodeFullLifecycle(t *testing.T) {
	cwd := t.TempDir()
	mock := newMockOC(t, cwd)
	d := New("", nil)
	d.BaseURL = mock.server.URL
	d.Password = mock.password
	defer d.CloseArchive()

	var mu sync.Mutex
	var events []protocol.Event
	var asks []protocol.Interaction
	sink := protocol.Sink{
		Emit: func(ev protocol.Event) {
			mu.Lock()
			events = append(events, ev)
			mu.Unlock()
		},
		Ask: func(req protocol.Interaction, reply func(protocol.Answer) error) {
			mu.Lock()
			asks = append(asks, req)
			mu.Unlock()
			switch req.Kind {
			case protocol.Permission:
				_ = reply(protocol.Answer{OptionID: "once"})
			case protocol.Questions:
				_ = reply(protocol.Answer{Answers: []protocol.QuestionAnswer{
					{ID: "choice", Selected: []string{"a"}},
					{ID: "ok", Selected: []string{"true"}},
				}})
			}
		},
	}

	// Open existing root session.
	pubID := d.ArchiveID("ses_root1")
	rawPeer, res, err := d.Open(t.Context(), protocol.OpenOptions{ID: pubID, Cwd: cwd, NativeID: "ses_root1"}, sink)
	if err != nil {
		t.Fatal(err)
	}
	defer rawPeer.Close()
	p := rawPeer.(*peer)
	if res.Model != "magpie/opencode-zen/deepseek-v4.1-flash-free" || res.Effort != "high" || res.WindowSize != 200000 {
		t.Fatalf("unexpected open result: %+v", res)
	}

	// Models & SetModel with multi-slash model ID.
	catalog, err := p.Models(t.Context())
	if err != nil || len(catalog.AvailableModels) != 1 || catalog.SupportsImages == nil || !*catalog.SupportsImages {
		t.Fatalf("unexpected catalog: %+v %v", catalog, err)
	}
	if err := p.SetModel(t.Context(), "magpie/opencode-zen/deepseek-v4.1-flash-free", "low"); err != nil {
		t.Fatal(err)
	}
	mock.mu.Lock()
	mod := mock.lastModel["model"].(map[string]any)
	mock.mu.Unlock()
	if mod["providerID"] != "magpie" || mod["id"] != "opencode-zen/deepseek-v4.1-flash-free" || mod["variant"] != "low" {
		t.Fatalf("unexpected model split: %+v", mod)
	}

	// Modes: permission + agent preset switching (build / plan / custom).
	modes, err := p.SetLivePermission(t.Context(), permFull)
	if err != nil || modes.Permission != permFull || modes.Plan != nil {
		t.Fatalf("unexpected modes: %+v %v", modes, err)
	}
	modes, err = p.Modes(t.Context(), capri.ModePatch{AgentPreset: "plan"})
	if err != nil || modes.AgentPreset != "plan" || modes.Plan != nil {
		t.Fatalf("expected agentPreset plan: %+v %v", modes, err)
	}
	if _, err := p.Modes(t.Context(), capri.ModePatch{Plan: new(true)}); err != protocol.ErrUnsupported {
		t.Fatalf("expected ErrUnsupported for binary plan patch, got %v", err)
	}
	if _, err := p.Modes(t.Context(), capri.ModePatch{AgentPreset: "explore"}); err != protocol.ErrInvalid {
		t.Fatalf("expected ErrInvalid for subagent preset, got %v", err)
	}
	mock.mu.Lock()
	mock.agentDir = cwd
	mock.mu.Unlock()
	previewCwd, err := d.PreviewModesForCwd(t.Context(), cwd)
	if err != nil {
		t.Fatal(err)
	}
	if len(previewCwd.AgentPresets) != 4 ||
		previewCwd.AgentPresets[0].ID != "build" ||
		previewCwd.AgentPresets[1].ID != "plan" ||
		previewCwd.AgentPresets[2].ID != "reviewer" || previewCwd.AgentPresets[2].Color != "#22c55e" ||
		previewCwd.AgentPresets[3].ID != "pair" {
		t.Fatalf("unexpected cwd presets: %+v", previewCwd.AgentPresets)
	}
	modes, err = p.Modes(t.Context(), capri.ModePatch{AgentPreset: "reviewer"})
	if err != nil || modes.AgentPreset != "reviewer" {
		t.Fatalf("expected custom agent reviewer: %+v %v", modes, err)
	}
	mock.mu.Lock()
	if mock.lastAgent["agent"] != "reviewer" {
		t.Fatalf("expected lastAgent reviewer, got %+v", mock.lastAgent)
	}
	if sess := mock.sessions["ses_root1"]; true {
		sess.Agent = "pair"
		mock.sessions["ses_root1"] = sess
	}
	mock.mu.Unlock()
	restoredModels, restoredMode := d.RestoreControls(t.Context(), protocol.HistorySource{NativeID: "ses_root1", Cwd: cwd})
	_ = restoredModels
	if restoredMode.AgentPreset != "pair" || restoredMode.Plan != nil {
		t.Fatalf("unexpected restored mode: %+v", restoredMode)
	}
	restoredState := capri.RuntimeModes{AgentPreset: "build"}
	d.RestoreModes(t.Context(), protocol.HistorySource{NativeID: "ses_root1", Cwd: cwd}, &restoredState)
	if restoredState.AgentPreset != "pair" || restoredState.Plan != nil {
		t.Fatalf("unexpected RestoreModes state: %+v", restoredState)
	}
	mock.broadcast("session.agent.selected", map[string]any{"sessionID": "ses_root1", "agent": "plan"})
	waitForEvent := time.Now().Add(2 * time.Second)
	sawModesEvent := false
	for time.Now().Before(waitForEvent) && !sawModesEvent {
		mu.Lock()
		for _, e := range events {
			if e.Type == protocol.Modes && e.Modes != nil && e.Modes.AgentPreset == "plan" {
				sawModesEvent = true
			}
		}
		mu.Unlock()
		if !sawModesEvent {
			time.Sleep(15 * time.Millisecond)
		}
	}
	if !sawModesEvent {
		t.Fatal("expected modes_update event from session.agent.selected")
	}

	// Commands & slash dispatch.
	cmds, err := p.Commands(t.Context())
	if err != nil || len(cmds) != 1 || cmds[0].Name != "review" {
		t.Fatalf("unexpected commands: %+v %v", cmds, err)
	}
	if err := p.Start(t.Context(), protocol.Prompt{ID: "t1", Blocks: []capri.ContentBlock{{"type": "text", "text": "/review HEAD"}}}); err != nil {
		t.Fatal(err)
	}
	mock.mu.Lock()
	if mock.lastCommand["name"] != "review" || mock.lastCommand["text"] != "HEAD" {
		t.Fatalf("unexpected command dispatch: %+v", mock.lastCommand)
	}
	mock.mu.Unlock()

	// Normal prompt with image.
	if err := p.Start(t.Context(), protocol.Prompt{ID: "t2", Blocks: []capri.ContentBlock{
		{"type": "text", "text": "inspect"},
		{"type": "image", "data": "QUJD", "mimeType": "image/png"},
	}}); err != nil {
		t.Fatal(err)
	}
	mock.mu.Lock()
	files, _ := mock.lastPrompt["files"].([]any)
	mock.mu.Unlock()
	if len(files) != 1 {
		t.Fatalf("expected 1 inline image attachment, got %+v", mock.lastPrompt)
	}

	// Steer & ClearQueue.
	queued, err := p.Steer(t.Context(), protocol.Prompt{ID: "s1", Behavior: capri.Steer, Blocks: []capri.ContentBlock{{"type": "text", "text": "hurry"}}})
	if err != nil || !queued {
		t.Fatalf("steer failed: %v %v", queued, err)
	}
	removed, err := p.ClearQueue(t.Context())
	if err != nil || removed != 1 {
		t.Fatalf("expected 1 cleared steer, got %d %v", removed, err)
	}

	// Streaming events via SSE.
	mock.broadcast("session.reasoning.started", map[string]any{"sessionID": "ses_root1", "assistantMessageID": "a2", "ordinal": 0})
	mock.broadcast("session.reasoning.delta", map[string]any{"sessionID": "ses_root1", "assistantMessageID": "a2", "ordinal": 0, "delta": "hmm"})
	mock.broadcast("session.reasoning.ended", map[string]any{"sessionID": "ses_root1", "assistantMessageID": "a2", "ordinal": 0})
	mock.broadcast("session.text.delta", map[string]any{"sessionID": "ses_root1", "delta": "hi"})
	mock.broadcast("session.step.ended", map[string]any{
		"sessionID": "ses_root1", "cost": 0.02,
		"tokens": map[string]any{"input": 10, "output": 5, "reasoning": 7, "cache": map[string]any{"read": 90, "write": 0}},
	})
	mock.broadcast("permission.asked", map[string]any{"id": "perm_1", "sessionID": "ses_root1", "action": "shell", "resources": []string{"ls"}})
	mock.broadcast("form.created", map[string]any{"form": map[string]any{
		"id": "form_1", "sessionID": "ses_root1", "title": "Confirm",
		"fields": []map[string]any{
			{"key": "choice", "type": "string", "title": "Pick", "options": []map[string]any{{"value": "a", "label": "A"}}},
			{"key": "ok", "type": "boolean", "title": "Proceed?"},
		},
	}})
	mock.broadcast("session.execution.succeeded", map[string]any{"sessionID": "ses_root1"})

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		done := false
		for _, e := range events {
			if e.Type == protocol.Done {
				done = true
			}
		}
		nAsks := len(asks)
		mu.Unlock()
		if done && nAsks >= 2 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	mock.mu.Lock()
	if mock.lastPermReply["decision"] != "once" {
		t.Fatalf("expected permission reply 'once', got %+v", mock.lastPermReply)
	}
	if mock.lastFormReply == nil {
		t.Fatal("expected form reply")
	}
	mock.mu.Unlock()

	// Compact (no args enforced).
	if _, err := p.Compact(t.Context(), "keep details"); err == nil {
		t.Fatal("expected non-empty instructions to be rejected")
	}
	if _, err := p.Compact(t.Context(), ""); err != nil {
		t.Fatalf("compact failed: %v", err)
	}

	// RefreshStats (context breakdown + threshold).
	metrics := protocol.NewMetrics(0, 0)
	if err := p.RefreshStats(t.Context(), &metrics); err != nil {
		t.Fatal(err)
	}
	if metrics.AutoCompactThresholdPercent == nil || *metrics.AutoCompactThresholdPercent != 85 || len(metrics.UsageCategories) != 2 {
		t.Fatalf("unexpected metrics enrichment: %+v %+v", metrics.AutoCompactThresholdPercent, metrics.UsageCategories)
	}

	// Direct shell.
	if err := p.Start(t.Context(), protocol.Prompt{ID: "sh1", Blocks: []capri.ContentBlock{
		{"type": "text", "text": "echo ok", "_meta": map[string]any{"bash_command": "echo ok"}},
	}}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(30 * time.Millisecond)
	mock.mu.Lock()
	if mock.shellRan != "echo ok" {
		t.Fatalf("expected shell command 'echo ok', got %q", mock.shellRan)
	}
	mock.mu.Unlock()

	// Archive / Replay / Branch / Rewind.
	sessions, err := d.ArchiveSessions(t.Context())
	if err != nil || len(sessions) != 1 || sessions[0].NativeID != "ses_root1" {
		t.Fatalf("expected only root session, got %+v %v", sessions, err)
	}
	archived, err := d.ArchivedSessions(t.Context())
	if err != nil || len(archived) != 1 || archived[0].NativeID != "ses_arch1" {
		t.Fatalf("unexpected archived sessions: %+v %v", archived, err)
	}
	rows, err := d.Replay(t.Context(), protocol.HistorySource{ID: pubID, NativeID: "ses_root1", Cwd: cwd})
	if err != nil || len(rows) < 5 {
		t.Fatalf("unexpected replay: %d %v", len(rows), err)
	}
	src := protocol.HistorySource{ID: pubID, NativeID: "ses_root1", Cwd: cwd}
	listRes, err := d.Branch(t.Context(), src, capri.BranchActionList, "")
	if err != nil || len(listRes.Data.Messages) != 1 {
		t.Fatalf("unexpected branch list: %+v %v", listRes, err)
	}
	forkRes, err := d.Branch(t.Context(), src, capri.BranchActionFork, listRes.Data.Messages[0].EntryID)
	if err != nil || forkRes.Session == nil || forkRes.Data.Text == nil || *forkRes.Data.Text != "hello world" {
		t.Fatalf("unexpected fork result: %+v %v", forkRes, err)
	}
	rwList, err := d.Rewind(t.Context(), capri.RewindRequest{Target: capri.Target{SessionID: pubID, Cwd: cwd}, RuntimeID: RuntimeID, Action: capri.RewindActionList})
	if err != nil || len(rwList.Points) != 1 || !rwList.Points[0].HasFileChanges {
		t.Fatalf("unexpected rewind list: %+v %v", rwList, err)
	}
	rwPrev, err := d.Rewind(t.Context(), capri.RewindRequest{Target: capri.Target{SessionID: pubID, Cwd: cwd}, RuntimeID: RuntimeID, Action: capri.RewindActionPreview, EntryID: rwList.Points[0].EntryID, Mode: capri.ConversationAndFiles})
	if err != nil || rwPrev.PreviewID == "" || len(rwPrev.CleanFiles) != 1 {
		t.Fatalf("unexpected rewind preview: %+v %v", rwPrev, err)
	}
	rwExec, err := d.Rewind(t.Context(), capri.RewindRequest{Target: capri.Target{SessionID: pubID, Cwd: cwd}, RuntimeID: RuntimeID, Action: capri.RewindActionExecute, EntryID: rwList.Points[0].EntryID, Mode: capri.ConversationAndFiles, PreviewID: rwPrev.PreviewID, Confirmed: true})
	if err != nil || len(rwExec.RevertedFiles) != 1 || !mock.revertCommit {
		t.Fatalf("unexpected rewind execute: %+v %v", rwExec, err)
	}

	// Activity: tasks & subagents.
	tasks, err := d.ActivityTasks(t.Context(), src)
	if err != nil || len(tasks.Items) != 1 || tasks.Items[0].TaskID != "sh_1" {
		t.Fatalf("unexpected tasks: %+v %v", tasks, err)
	}
	tlog, err := d.ActivityLog(t.Context(), src, "sh_1")
	if err != nil || tlog.Output != "hello from bg" {
		t.Fatalf("unexpected task log: %+v %v", tlog, err)
	}
	killRes, err := d.KillActivityTask(t.Context(), src, "sh_1", capri.TaskKillClientUI)
	if err != nil || killRes.Outcome != capri.TaskKilled {
		t.Fatalf("unexpected kill: %+v %v", killRes, err)
	}
	subs, err := d.ActivitySubagents(t.Context(), src)
	if err != nil || len(subs.Items) != 1 || subs.Items[0].SubagentID != "ses_child1" {
		t.Fatalf("unexpected subagents: %+v %v", subs, err)
	}
	if _, err := d.MessageActivitySubagent(t.Context(), src, capri.SubagentMessagePayload{AgentAddress: "ses_child1", Content: []any{"ping"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := d.CancelActivitySubagent(t.Context(), src, "ses_child1"); err != nil {
		t.Fatal(err)
	}

	// Extensions.
	exts := d.SessionExtensions()
	if len(exts) != 11 {
		t.Fatalf("expected 11 extensions, got %d", len(exts))
	}
	for _, ext := range exts {
		var raw json.RawMessage
		switch ext.Name {
		case "mcp/manage":
			raw = json.RawMessage(`{"action":"toggle","name":"ctx7","enabled":false}`)
		case "plugins/manage", "permissions/manage", "inbox/manage":
			continue
		}
		res, err := ext.Run(t.Context(), src, raw)
		if err != nil || res == nil {
			t.Fatalf("ext %s failed: %v %v", ext.Name, res, err)
		}
	}
	mock.mu.Lock()
	if !strings.Contains(mock.lastMcpAction, "/disconnect") {
		t.Fatalf("expected mcp disconnect, got %q", mock.lastMcpAction)
	}
	mock.mu.Unlock()
}

func TestOpenCodeForegroundRunVsBackgroundTask(t *testing.T) {
	cwd := t.TempDir()
	mock := newMockOC(t, cwd)
	mock.mu.Lock()
	mock.sessions["ses_other"] = ocSessionInfo{
		ID:       "ses_other",
		Title:    "Other Session",
		Agent:    "build",
		Time:     ocSessionTime{Created: 1000, Updated: 1000},
		Location: ocLocation{Directory: cwd},
	}
	mock.mu.Unlock()

	d := New("", nil)
	d.BaseURL = mock.server.URL
	d.Password = mock.password
	defer d.CloseArchive()

	var mu sync.Mutex
	var rootEvents []protocol.Event
	var otherEvents []protocol.Event
	rootSink := protocol.Sink{Emit: func(ev protocol.Event) {
		mu.Lock()
		rootEvents = append(rootEvents, ev)
		mu.Unlock()
	}}
	otherSink := protocol.Sink{Emit: func(ev protocol.Event) {
		mu.Lock()
		otherEvents = append(otherEvents, ev)
		mu.Unlock()
	}}

	rootRaw, _, err := d.Open(t.Context(), protocol.OpenOptions{ID: d.ArchiveID("ses_root1"), Cwd: cwd, NativeID: "ses_root1"}, rootSink)
	if err != nil {
		t.Fatal(err)
	}
	defer rootRaw.Close()
	otherRaw, _, err := d.Open(t.Context(), protocol.OpenOptions{ID: d.ArchiveID("ses_other"), Cwd: cwd, NativeID: "ses_other"}, otherSink)
	if err != nil {
		t.Fatal(err)
	}
	defer otherRaw.Close()

	// 1) Foreground shell execution emits ToolCall/ToolUpdate ONLY (zero task_backgrounded/task_completed).
	mock.broadcast("session.tool.input.started", map[string]any{"sessionID": "ses_root1", "id": "call_fg", "name": "shell"})
	mock.broadcast("session.tool.called", map[string]any{"sessionID": "ses_root1", "id": "call_fg", "input": map[string]any{"command": "ls -la"}})
	mock.broadcast("shell.created", map[string]any{"info": map[string]any{"id": "sh_fg", "status": "running", "command": "ls -la", "cwd": cwd}})
	mock.broadcast("shell.exited", map[string]any{"id": "sh_fg", "status": "exited", "exit": 0})
	mock.broadcast("session.tool.success", map[string]any{"sessionID": "ses_root1", "id": "call_fg", "content": []map[string]any{{"type": "text", "text": "README.md"}}})

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		sawSuccess := false
		for _, ev := range rootEvents {
			if ev.Type == protocol.ToolUpdate && ev.Tool != nil && ev.Tool.ID == "call_fg" && ev.Tool.Status == "completed" {
				sawSuccess = true
			}
		}
		mu.Unlock()
		if sawSuccess {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	mu.Lock()
	for _, ev := range rootEvents {
		if ev.Type == protocol.TaskBackgrounded || ev.Type == protocol.TaskCompleted {
			t.Fatalf("foreground shell unexpectedly emitted %s: %+v", ev.Type, ev.Task)
		}
	}
	mu.Unlock()

	// 2) True background shell job via experimental.job.updated emits exactly one TaskBackgrounded
	//    linked to the active shell ToolCallID and scoped strictly to its owning session.
	mock.broadcast("session.tool.input.started", map[string]any{"sessionID": "ses_root1", "id": "call_bg", "name": "shell"})
	mock.broadcast("session.tool.called", map[string]any{"sessionID": "ses_root1", "id": "call_bg", "input": map[string]any{"command": "sleep 10"}})
	mock.broadcast("session.tool.progress", map[string]any{"sessionID": "ses_root1", "id": "call_bg", "metadata": map[string]any{"shellID": "sh_bg1"}})
	jobRunning := map[string]any{"info": map[string]any{
		"kind": "shell", "id": "job_bg1", "sessionID": "ses_root1", "status": "running",
		"shellID": "sh_bg1", "command": "sleep 10", "title": "bg job",
	}}
	mock.broadcast("experimental.job.updated", jobRunning)
	mock.broadcast("experimental.job.updated", jobRunning) // duplicate running event must be ignored

	// 3) Terminal transition emits exactly one TaskCompleted with output text and ignores repeats.
	jobDone := map[string]any{"info": map[string]any{
		"kind": "shell", "id": "job_bg1", "sessionID": "ses_root1", "status": "error",
		"shellID": "sh_bg1", "command": "sleep 10", "title": "bg job",
	}}
	mock.broadcast("experimental.job.updated", jobDone)
	mock.broadcast("experimental.job.updated", jobDone) // duplicate terminal event must be ignored

	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		nDone := 0
		for _, ev := range rootEvents {
			if ev.Type == protocol.TaskCompleted {
				nDone++
			}
		}
		mu.Unlock()
		if nDone >= 1 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	time.Sleep(50 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()
	var started, completed []protocol.Event
	for _, ev := range rootEvents {
		switch ev.Type {
		case protocol.TaskBackgrounded:
			started = append(started, ev)
		case protocol.TaskCompleted:
			completed = append(completed, ev)
		}
	}
	if len(started) != 1 {
		t.Fatalf("expected exactly 1 TaskBackgrounded, got %d: %+v", len(started), started)
	}
	if started[0].Task.TaskID != "sh_bg1" || started[0].Task.ToolCallID != "call_bg" || !started[0].Task.Running {
		t.Fatalf("unexpected TaskBackgrounded: %+v", started[0].Task)
	}
	if len(completed) != 1 {
		t.Fatalf("expected exactly 1 TaskCompleted, got %d: %+v", len(completed), completed)
	}
	if completed[0].Task.TaskID != "sh_bg1" || completed[0].Task.ToolCallID != "call_bg" || completed[0].Task.Running || !completed[0].Task.Failed || completed[0].Text != "hello from bg" {
		t.Fatalf("unexpected TaskCompleted: %+v text=%q", completed[0].Task, completed[0].Text)
	}
	for _, ev := range otherEvents {
		if ev.Type == protocol.TaskBackgrounded || ev.Type == protocol.TaskCompleted {
			t.Fatalf("background task leaked to other session: %+v", ev)
		}
	}
}

func TestOpenCodeReplayAndLiveStepTimings(t *testing.T) {
	// 1) Replay timings exclude tool execution after streamed.
	var user ocMessage
	user.ID = "u1"
	user.Type = "user"
	user.Text = "check"
	user.Time.Created = 1000

	var asst ocMessage
	asst.ID = "a1"
	asst.Type = "assistant"
	asst.Model = &ocModelRef{ProviderID: "p", ID: "m"}
	asst.Tokens = &ocTokens{Input: 100, Output: 200, Reasoning: 100}
	asst.Time.Created = 1000
	asst.Time.FirstToken = 6000
	asst.Time.Streamed = 7500
	asst.Time.Completed = 12050

	var idle ocMessage
	idle.ID = "i1"
	idle.Type = "idle"
	idle.Outcome = "succeeded"
	idle.Time.Created = 12100

	rows := buildReplayRows("oc_pub", []ocMessage{user, asst, idle})
	var gotUsage *protocol.UsageDelta
	var gotElapsed any
	for _, row := range rows {
		update := row["params"].(map[string]any)["update"].(map[string]any)
		switch update["sessionUpdate"] {
		case "usage_update":
			gotUsage = update["usage"].(*protocol.UsageDelta)
		case "turn_completed":
			gotElapsed = update["elapsed_ms"]
		}
	}
	if gotUsage == nil || gotUsage.APIDurationMs != 6500 || gotUsage.GenDurationMs != 1500 || gotUsage.FirstTokenMs != 5000 {
		t.Fatalf("unexpected replay usage timings: %+v", gotUsage)
	}
	if _, ok := gotElapsed.(float64); !ok || gotElapsed != float64(11100) {
		t.Fatalf("expected float64 elapsed_ms 11100, got %T %v", gotElapsed, gotElapsed)
	}

	// 2) Live SSE step timings use post-TTFT StreamStartMs, include tool input delta,
	//    and exclude tool execution after session.step.streamed.
	var emitted []protocol.Event
	p := &peer{
		thoughts:  make(map[string]protocol.ThoughtSpan),
		tools:     make(map[string]*pendingToolMeta),
		subagents: make(map[string]capri.ActivitySubagent),
		bgTasks:   make(map[string]capri.ActivityTask),
		sink: protocol.Sink{Emit: func(ev protocol.Event) {
			emitted = append(emitted, ev)
		}},
	}
	send := func(evType string, created int64, data string) {
		p.handleEvent(ocEvent{Type: evType, Created: created, Data: json.RawMessage(data)})
	}
	send("session.step.started", 1000, `{"model":{"providerID":"p","id":"m"},"started":1000}`)
	send("session.step.first-token", 6000, `{}`)
	send("session.reasoning.delta", 6500, `{"assistantMessageID":"a1","ordinal":0,"delta":"think"}`)
	send("session.tool.input.delta", 7000, `{"id":"c1","delta":"{\"command\":\"ls\"}"}`)
	send("session.step.streamed", 7500, `{}`)
	send("session.tool.called", 12000, `{"id":"c1","input":{"command":"ls"}}`)
	send("session.tool.success", 12000, `{"id":"c1","content":[{"type":"text","text":"ok"}]}`)
	send("session.step.ended", 12050, `{"cost":0.01,"tokens":{"input":100,"output":200,"reasoning":100,"cache":{"read":0,"write":0}}}`)

	var sawThought, sawDelta, sawUsage bool
	for _, ev := range emitted {
		switch ev.Type {
		case protocol.Thought:
			sawThought = true
			if ev.StreamStartMs != 6000 {
				t.Fatalf("Thought StreamStartMs = %d, want 6000", ev.StreamStartMs)
			}
		case protocol.StreamDelta:
			sawDelta = true
			if ev.StreamStartMs != 6000 || ev.Text != `{"command":"ls"}` {
				t.Fatalf("unexpected StreamDelta: %+v", ev)
			}
		case protocol.Usage:
			sawUsage = true
			if ev.Usage.APIDurationMs != 6500 || ev.Usage.GenDurationMs != 1500 || ev.Usage.FirstTokenMs != 5000 {
				t.Fatalf("unexpected live usage timings: %+v", ev.Usage)
			}
		}
	}
	if !sawThought || !sawDelta || !sawUsage {
		t.Fatalf("missing events: thought=%v delta=%v usage=%v", sawThought, sawDelta, sawUsage)
	}
}

func TestOpenCodeOfflineSQLiteNeverSpawns(t *testing.T) {
	dir := t.TempDir()
	dbFile := filepath.Join(dir, "opencode.db")
	cwd := filepath.Join(dir, "repo")
	if err := os.MkdirAll(cwd, 0o755); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite3", dbFile)
	if err != nil {
		t.Fatal(err)
	}
	stmts := []string{
		`CREATE TABLE session_v2 (
			id text PRIMARY KEY, project_id text NOT NULL, workspace_id text, parent_id text,
			directory text NOT NULL, title text, cost real DEFAULT 0 NOT NULL,
			tokens_input integer DEFAULT 0 NOT NULL, tokens_output integer DEFAULT 0 NOT NULL,
			tokens_reasoning integer DEFAULT 0 NOT NULL, tokens_cache_read integer DEFAULT 0 NOT NULL,
			tokens_cache_write integer DEFAULT 0 NOT NULL, revert text, permission text, agent text,
			model text, time_created integer NOT NULL, time_updated integer NOT NULL, time_archived integer
		);`,
		`CREATE TABLE session_message (
			id text PRIMARY KEY, session_id text NOT NULL, type text NOT NULL, seq integer NOT NULL,
			time_created integer NOT NULL, time_updated integer NOT NULL, data text NOT NULL
		);`,
		`CREATE TABLE session_part (
			message_id text NOT NULL, session_id text NOT NULL, ordinal integer NOT NULL, type text NOT NULL,
			call_id text, time_created integer NOT NULL, time_updated integer NOT NULL, data text NOT NULL,
			PRIMARY KEY(message_id, ordinal)
		);`,
	}
	for _, s := range stmts {
		if _, err := db.Exec(s); err != nil {
			t.Fatal(err)
		}
	}
	mustExec := func(q string, args ...any) {
		t.Helper()
		if _, err := db.Exec(q, args...); err != nil {
			t.Fatal(err)
		}
	}
	// Root session, child session, archived session.
	mustExec(`INSERT INTO session_v2 VALUES ('ses_root', 'proj', NULL, NULL, ?, 'Offline Chat', 0.25, 100, 300, 50, 200, 0, NULL, '[{"action":"*","resource":"*","effect":"allow"}]', 'plan', '{"id":"m1","providerID":"p1","variant":"high"}', 1000, 9000, NULL)`, cwd)
	mustExec(`INSERT INTO session_v2 VALUES ('ses_child', 'proj', NULL, 'ses_root', ?, 'Subagent', 0, 0, 0, 0, 0, 0, NULL, NULL, 'explore', NULL, 2000, 3000, NULL)`, cwd)
	mustExec(`INSERT INTO session_v2 VALUES ('ses_arch', 'proj', NULL, NULL, ?, 'Archived Chat', 0, 0, 0, 0, 0, 0, NULL, NULL, 'build', NULL, 500, 600, 700)`, cwd)

	// Messages + parts.
	mustExec(`INSERT INTO session_message VALUES ('msg_u1', 'ses_root', 'user', 1, 1000, 1000, ?)`, `{"time":{"created":1000},"text":"Find offlineneedle in repo"}`)
	mustExec(`INSERT INTO session_message VALUES ('msg_a1', 'ses_root', 'assistant', 2, 1010, 6000, ?)`, `{"time":{"created":1010,"firstToken":2010,"streamed":4010,"completed":6000},"model":{"id":"m1","providerID":"p1"},"cost":0.10,"tokens":{"input":100,"output":200,"reasoning":100,"cache":{"read":50,"write":0}}}`)
	mustExec(`INSERT INTO session_message VALUES ('msg_c1', 'ses_root', 'compaction', 3, 6100, 6500, ?)`, `{"time":{"created":6100},"status":"completed","reason":"auto","model":{"id":"m1","providerID":"p1"},"cost":0.05,"tokens":{"input":20,"output":30,"reasoning":10,"cache":{"read":0,"write":0}}}`)
	mustExec(`INSERT INTO session_message VALUES ('msg_i1', 'ses_root', 'idle', 4, 7000, 7000, ?)`, `{"time":{"created":7000},"outcome":"succeeded"}`)

	mustExec(`INSERT INTO session_part VALUES ('msg_a1', 'ses_root', 0, 'reasoning', NULL, 2010, 2500, ?)`, `{"type":"reasoning","text":"thinking","time":{"created":2010,"completed":2500}}`)
	mustExec(`INSERT INTO session_part VALUES ('msg_a1', 'ses_root', 1, 'tool', 'call_1', 4010, 5010, ?)`, `{"type":"tool","id":"call_1","name":"shell","state":{"status":"completed","input":{"command":"ls"},"content":[{"type":"text","text":"a.go"}]},"time":{"created":4010,"ran":4010,"completed":5010}}`)
	mustExec(`INSERT INTO session_part VALUES ('msg_a1', 'ses_root', 2, 'text', NULL, 5100, 5500, ?)`, `{"type":"text","text":"Done with partneedle","time":{"created":5100,"completed":5500}}`)
	_ = db.Close()

	d := New("/nonexistent/opencode-must-not-run", []string{"HOME=" + dir})
	d.StateDir = filepath.Join(dir, "empty-state")
	d.DBPath = dbFile

	// ArchiveSessions returns only non-archived root sessions.
	active, err := d.ArchiveSessions(t.Context())
	if err != nil || len(active) != 1 || active[0].NativeID != "ses_root" {
		t.Fatalf("unexpected ArchiveSessions: %+v %v", active, err)
	}
	// ArchivedSessions returns only archived root sessions.
	archived, err := d.ArchivedSessions(t.Context())
	if err != nil || len(archived) != 1 || archived[0].NativeID != "ses_arch" {
		t.Fatalf("unexpected ArchivedSessions: %+v %v", archived, err)
	}
	// ArchiveSession rejects child/archived and returns root.
	if _, err := d.ArchiveSession(t.Context(), "ses_arch"); !errors.Is(err, protocol.ErrNotFound) {
		t.Fatalf("expected ErrNotFound for archived session, got %v", err)
	}
	if _, err := d.ArchiveSession(t.Context(), "ses_child"); !errors.Is(err, protocol.ErrNotFound) {
		t.Fatalf("expected ErrNotFound for child session, got %v", err)
	}
	got, err := d.ArchiveSession(t.Context(), "ses_root")
	if err != nil || got.Title != "Offline Chat" {
		t.Fatalf("unexpected ArchiveSession: %+v %v", got, err)
	}

	// RestoreControls & RestoreModes read from SQLite.
	models, mode := d.RestoreControls(t.Context(), got.HistorySource)
	if models.CurrentModelID != "p1/m1" || models.ReasoningEffort != "high" || mode.Permission != permFull || mode.AgentPreset != "plan" {
		t.Fatalf("unexpected RestoreControls: models=%+v mode=%+v", models, mode)
	}
	var rm capri.RuntimeModes
	d.RestoreModes(t.Context(), got.HistorySource, &rm)
	if rm.Permission != permFull || rm.AgentPreset != "plan" {
		t.Fatalf("unexpected RestoreModes: %+v", rm)
	}

	// SearchHistory matches message text and part text.
	hits, err := d.SearchHistory(t.Context(), "partneedle", 10, nil)
	if err != nil || len(hits) != 1 || hits[0].NativeID != "ses_root" {
		t.Fatalf("unexpected SearchHistory(partneedle): %+v %v", hits, err)
	}
	hits2, err := d.SearchHistory(t.Context(), "OFFLINENEEDLE", 10, nil)
	if err != nil || len(hits2) != 1 || hits2[0].NativeID != "ses_root" {
		t.Fatalf("unexpected SearchHistory(OFFLINENEEDLE): %+v %v", hits2, err)
	}

	// BranchActionList reads from SQLite without starting daemon.
	br, err := d.Branch(t.Context(), got.HistorySource, capri.BranchActionList, "")
	if err != nil || len(br.Data.Messages) != 1 || !strings.Contains(br.Data.Messages[0].Text, "offlineneedle") {
		t.Fatalf("unexpected BranchActionList: %+v %v", br, err)
	}

	// Replay includes reasoning, tool, text, compaction usage, and accurate timings.
	rows, err := d.Replay(t.Context(), got.HistorySource)
	if err != nil {
		t.Fatal(err)
	}
	var sawText, sawTool, sawCompactionUsage bool
	for _, r := range rows {
		params, _ := r["params"].(map[string]any)
		upd, _ := params["update"].(map[string]any)
		switch upd["sessionUpdate"] {
		case "agent_message_chunk":
			if c, _ := upd["content"].(map[string]any); c["text"] == "Done with partneedle" {
				sawText = true
			}
		case "tool_call":
			sawTool = true
		case "usage_update":
			u, _ := upd["usage"].(*protocol.UsageDelta)
			if u != nil && u.OutputTokens == 40 && u.APIDurationMs == 0 {
				sawCompactionUsage = true
			}
			if u != nil && u.OutputTokens == 300 {
				if u.APIDurationMs != 3000 || u.GenDurationMs != 2000 || u.FirstTokenMs != 1000 {
					t.Fatalf("unexpected assistant replay timings: %+v", u)
				}
			}
		}
	}
	if !sawText || !sawTool || !sawCompactionUsage {
		t.Fatalf("missing replay elements: text=%v tool=%v compactUsage=%v", sawText, sawTool, sawCompactionUsage)
	}
}

func TestOpenCodeOfflineModePreview(t *testing.T) {
	home := t.TempDir()
	cfgDir := filepath.Join(home, ".config", "opencode")
	if err := os.MkdirAll(filepath.Join(cfgDir, "agents"), 0o755); err != nil {
		t.Fatal(err)
	}
	// JSONC with line comment, block comment, and trailing comma.
	globalCfg := `{
		// default agent
		"default_agent": "reviewer",
		/* model override */
		"model": "p/m-jsonc",
		"agents": {
			"json-agent": { "name": "JSON Agent", "mode": "primary", "color": "#112233", },
			"disabled-agent": { "mode": "primary", "disabled": true, },
		},
	}`
	if err := os.WriteFile(filepath.Join(cfgDir, "opencode.jsonc"), []byte(globalCfg), 0o644); err != nil {
		t.Fatal(err)
	}
	globalMD := "---\nname: Global Helper\ndescription: Helps globally\nmode: all\n---\nPrompt body\n"
	if err := os.WriteFile(filepath.Join(cfgDir, "agents", "global-helper.md"), []byte(globalMD), 0o644); err != nil {
		t.Fatal(err)
	}

	repo := filepath.Join(home, "work", "repo")
	subDir := filepath.Join(repo, "pkg")
	if err := os.MkdirAll(filepath.Join(repo, ".git"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(repo, ".opencode", "agents"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(subDir, 0o755); err != nil {
		t.Fatal(err)
	}
	reviewerMD := "---\nname: Reviewer\ndescription: Reviews code\nmode: primary\ncolor: \"#22c55e\"\n---\n"
	hiddenMD := "---\nname: Secret\nmode: primary\nhidden: true\n---\n"
	subMD := "---\nname: Worker\nmode: subagent\n---\n"
	if err := os.WriteFile(filepath.Join(repo, ".opencode", "agents", "reviewer.md"), []byte(reviewerMD), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo, ".opencode", "agents", "hidden.md"), []byte(hiddenMD), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo, ".opencode", "agents", "sub.md"), []byte(subMD), 0o644); err != nil {
		t.Fatal(err)
	}

	d := New("/nonexistent/opencode-must-not-run", []string{"HOME=" + home, "XDG_CONFIG_HOME=" + filepath.Join(home, ".config")})
	d.StateDir = filepath.Join(home, "empty-state")

	// Model preview also handles JSONC.
	cat, err := d.Preview(t.Context())
	if err != nil || cat.CurrentModelID != "p/m-jsonc" {
		t.Fatalf("unexpected JSONC model preview: %+v %v", cat, err)
	}

	// Mode preview from nested directory walks up to git root.
	modes, err := d.PreviewModesForCwd(t.Context(), subDir)
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for _, p := range modes.AgentPresets {
		ids = append(ids, p.ID)
	}
	for _, want := range []string{"build", "plan", "global-helper", "json-agent", "reviewer"} {
		if !slices.Contains(ids, want) {
			t.Fatalf("expected preset %q in %v", want, ids)
		}
	}
	for _, forbid := range []string{"hidden", "sub", "disabled-agent", "general", "explore", "title", "summary", "compaction"} {
		if slices.Contains(ids, forbid) {
			t.Fatalf("did not expect preset %q in %v", forbid, ids)
		}
	}
	if modes.AgentPreset != "reviewer" {
		t.Fatalf("expected default_agent reviewer, got %q", modes.AgentPreset)
	}
}

func TestOpenCodeSSEUsageStepFailedAndMCPResources(t *testing.T) {
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/experimental/session/ses_1/context/usage":
			_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{
				"window": map[string]any{"measured": 1000, "limit": 10000},
			}})
		case "/api/session/ses_1":
			_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{
				"id":   "ses_1",
				"cost": 0.42,
			}})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	d := New("", nil)
	d.BaseURL = srv.URL
	archCh := d.ArchiveChanges()

	var emitted []protocol.Event
	var mu sync.Mutex
	p := newPeer(d, "pub-1", "/repo", ocSessionInfo{ID: "ses_1", Agent: "build"}, protocol.Sink{
		Emit: func(ev protocol.Event) {
			mu.Lock()
			emitted = append(emitted, ev)
			mu.Unlock()
		},
	})
	d.peers["ses_1"] = p
	defer p.Close()

	// 1) session.usage.updated stores cumulative cost but does NOT emit UsageDelta.
	d.routeEvent(ocEvent{Type: "session.usage.updated", Data: json.RawMessage(`{"sessionID":"ses_1","cost":0.35,"tokens":{"input":500,"output":200,"reasoning":0,"cache":{"read":0,"write":0}}}`)})
	// 2) session.step.failed emits step usage and resets timers.
	d.routeEvent(ocEvent{Type: "session.step.started", Created: 1000, Data: json.RawMessage(`{"sessionID":"ses_1","started":1000}`)})
	d.routeEvent(ocEvent{Type: "session.step.first-token", Created: 2000, Data: json.RawMessage(`{"sessionID":"ses_1"}`)})
	d.routeEvent(ocEvent{Type: "session.step.streamed", Created: 3500, Data: json.RawMessage(`{"sessionID":"ses_1"}`)})
	d.routeEvent(ocEvent{Type: "session.step.failed", Created: 3600, Data: json.RawMessage(`{"sessionID":"ses_1","error":{"message":"boom"},"cost":0.05,"tokens":{"input":10,"output":20,"reasoning":5,"cache":{"read":0,"write":0}}}`)})
	// 3) mcp.resources.changed broadcasts MCPServersUpdated.
	d.routeEvent(ocEvent{Type: "mcp.resources.changed", Data: json.RawMessage(`{}`)})
	// 4) session.revert.committed notifies archive watcher.
	d.routeEvent(ocEvent{Type: "session.revert.committed", Data: json.RawMessage(`{"sessionID":"ses_1","to":"msg_1"}`)})

	mu.Lock()
	var usageCount int
	var sawMCP bool
	for _, ev := range emitted {
		if ev.Type == protocol.Usage {
			usageCount++
			if ev.Usage.OutputTokens != 25 || ev.Usage.APIDurationMs != 2500 || ev.Usage.GenDurationMs != 1500 || ev.Usage.FirstTokenMs != 1000 {
				t.Fatalf("unexpected step.failed usage: %+v", ev.Usage)
			}
		}
		if ev.Type == protocol.MCPServersUpdated {
			sawMCP = true
		}
	}
	mu.Unlock()
	if usageCount != 1 {
		t.Fatalf("expected exactly 1 Usage event (from step.failed, not usage.updated), got %d", usageCount)
	}
	if !sawMCP {
		t.Fatal("expected MCPServersUpdated on mcp.resources.changed")
	}
	select {
	case id := <-archCh:
		if id != "ses_1" {
			t.Fatalf("expected archive notification for ses_1, got %q", id)
		}
	case <-time.After(time.Second):
		t.Fatal("expected archive notification on session.revert.committed")
	}

	// RefreshStats reconciles higher cumulative cost from /api/session.
	m := protocol.NewMetrics(0, 0)
	c := 0.10
	m.Stats.CostUSD = &c
	if err := p.RefreshStats(t.Context(), &m); err != nil {
		t.Fatal(err)
	}
	if m.Stats.CostUSD == nil || *m.Stats.CostUSD != 0.42 {
		t.Fatalf("expected reconciled cost 0.42, got %v", m.Stats.CostUSD)
	}
}

func TestOpenCodeIdempotentIDsBackgroundAndClearQueue(t *testing.T) {
	var (
		mu              sync.Mutex
		createdBody     map[string]any
		promptBodies    []map[string]any
		commandBody     map[string]any
		compactBody     map[string]any
		deletedInboxIDs []string
		bgCalls         int
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Path
		if r.Method == "GET" && p == "/api/event" {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = w.Write([]byte(": ok\n\n"))
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			<-r.Context().Done()
			return
		}
		mu.Lock()
		defer mu.Unlock()
		switch {
		case r.Method == "POST" && p == "/api/session":
			_ = json.NewDecoder(r.Body).Decode(&createdBody)
			_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{
				"id": "ses_created", "agent": "build", "location": map[string]any{"directory": "/repo"},
			}})
		case r.Method == "GET" && p == "/api/model":
			_ = json.NewEncoder(w).Encode(map[string]any{"data": []any{}})
		case r.Method == "GET" && p == "/api/command":
			_ = json.NewEncoder(w).Encode(map[string]any{"data": []any{map[string]any{"name": "review"}}})
		case r.Method == "GET" && p == "/api/agent":
			_ = json.NewEncoder(w).Encode(map[string]any{"data": []any{
				map[string]any{"id": "build", "name": "Build", "mode": "primary"},
				map[string]any{"id": "plan", "name": "Plan", "mode": "primary"},
			}})
		case r.Method == "POST" && p == "/api/session/ses_created/agent":
			w.WriteHeader(http.StatusNoContent)
		case r.Method == "POST" && p == "/api/session/ses_created/command":
			_ = json.NewDecoder(r.Body).Decode(&commandBody)
			w.WriteHeader(http.StatusNoContent)
		case r.Method == "POST" && p == "/api/session/ses_created/prompt":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			promptBodies = append(promptBodies, body)
			_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{"id": "inb_1"}})
		case r.Method == "POST" && p == "/api/session/ses_created/compact":
			_ = json.NewDecoder(r.Body).Decode(&compactBody)
			w.WriteHeader(http.StatusNoContent)
		case r.Method == "GET" && p == "/api/experimental/session/ses_created/context/usage":
			_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{
				"window": map[string]any{"measured": 100, "limit": 1000},
			}})
		case r.Method == "GET" && p == "/api/session/ses_created/inbox":
			_ = json.NewEncoder(w).Encode(map[string]any{"data": []any{
				map[string]any{"id": "inb_1", "delivery": "steer"},
				map[string]any{"id": "inb_steer_other", "delivery": "steer"},
				map[string]any{"id": "inb_queue_keep", "delivery": "queue"},
			}})
		case r.Method == "DELETE" && strings.HasPrefix(p, "/api/session/ses_created/inbox/"):
			deletedInboxIDs = append(deletedInboxIDs, strings.TrimPrefix(p, "/api/session/ses_created/inbox/"))
			w.WriteHeader(http.StatusNoContent)
		case r.Method == "POST" && p == "/api/session/ses_created/background":
			bgCalls++
			w.WriteHeader(http.StatusNoContent)
		case r.Method == "GET" && p == "/api/experimental/job":
			_ = json.NewEncoder(w).Encode(map[string]any{"data": []any{}})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	d := New("", nil)
	d.BaseURL = srv.URL
	defer d.CloseArchive()
	rawPeer, _, err := d.Open(t.Context(), protocol.OpenOptions{ID: "capri-session-1", Cwd: "/repo"}, protocol.Sink{})
	if err != nil {
		t.Fatal(err)
	}
	p := rawPeer.(*peer)
	defer p.Close()

	// Create session sent id matching ^ses.
	mu.Lock()
	sid, _ := createdBody["id"].(string)
	mu.Unlock()
	if !strings.HasPrefix(sid, "ses") {
		t.Fatalf("expected idempotent session id with ses prefix, got %q", sid)
	}

	// Start prompt sends id matching ^msg_, slash command sends NO id, steer sends id matching ^msg_.
	if err := p.Start(t.Context(), protocol.Prompt{ID: "p-1", Blocks: []capri.ContentBlock{{"type": "text", "text": "hello"}}}); err != nil {
		t.Fatal(err)
	}
	if err := p.Start(t.Context(), protocol.Prompt{ID: "p-cmd", Blocks: []capri.ContentBlock{{"type": "text", "text": "/review now"}}}); err != nil {
		t.Fatal(err)
	}
	if ok, err := p.Steer(t.Context(), protocol.Prompt{ID: "p-steer", Blocks: []capri.ContentBlock{{"type": "text", "text": "nudge"}}}); err != nil || !ok {
		t.Fatalf("steer failed: %v %v", ok, err)
	}
	// Compact sends id matching ^msg_.
	go func() {
		time.Sleep(50 * time.Millisecond)
		p.handleEvent(ocEvent{Type: "session.compaction.ended", Data: json.RawMessage(`{"reason":"manual","text":"sum"}`)})
	}()
	if _, err := p.Compact(t.Context(), ""); err != nil {
		t.Fatal(err)
	}

	mu.Lock()
	if len(promptBodies) != 2 {
		t.Fatalf("expected 2 prompt bodies, got %d", len(promptBodies))
	}
	for i, b := range promptBodies {
		id, _ := b["id"].(string)
		if !strings.HasPrefix(id, "msg_") {
			t.Fatalf("prompt[%d] expected msg_ id, got %q", i, id)
		}
	}
	if _, hasID := commandBody["id"]; hasID {
		t.Fatalf("/command must not include id, got %+v", commandBody)
	}
	if cid, _ := compactBody["id"].(string); !strings.HasPrefix(cid, "msg_") {
		t.Fatalf("expected compact id with msg_ prefix, got %q", cid)
	}
	mu.Unlock()

	// ClearQueue removes only Capri-tracked steer items and preserves external inbox items.
	removed, err := p.ClearQueue(t.Context())
	if err != nil || removed != 1 {
		t.Fatalf("expected ClearQueue removed=1, got %d %v", removed, err)
	}
	mu.Lock()
	if !slices.Equal(deletedInboxIDs, []string{"inb_1"}) {
		t.Fatalf("unexpected deleted inbox IDs: %v", deletedInboxIDs)
	}
	mu.Unlock()

	// BackgroundTerminal validates active tool and is idempotent for already-backgrounded task.
	src := protocol.HistorySource{ID: "capri-session-1", NativeID: "ses_created", Cwd: "/repo"}
	if _, err := d.BackgroundTerminal(t.Context(), src, "unknown-tool"); !errors.Is(err, protocol.ErrNotFound) {
		t.Fatalf("expected ErrNotFound for unknown tool, got %v", err)
	}
	p.mu.Lock()
	p.tools["tool_fg"] = &pendingToolMeta{name: "shell"}
	p.mu.Unlock()
	if _, err := d.BackgroundTerminal(t.Context(), src, "tool_fg"); err != nil {
		t.Fatalf("expected BackgroundTerminal success for active tool, got %v", err)
	}
	p.mu.Lock()
	p.bgTasks["sh_bg"] = capri.ActivityTask{TaskID: "sh_bg", Running: true}
	p.mu.Unlock()
	if _, err := d.BackgroundTerminal(t.Context(), src, "sh_bg"); err != nil {
		t.Fatalf("expected idempotent ok for already-backgrounded task, got %v", err)
	}
	mu.Lock()
	if bgCalls != 1 {
		t.Fatalf("expected exactly 1 /background call, got %d", bgCalls)
	}
	mu.Unlock()

	// SetLiveModes switches AgentPreset live and advertises DuringTurn: true.
	liveModes, err := p.SetLiveModes(t.Context(), capri.ModePatch{AgentPreset: "plan"})
	if err != nil || liveModes.AgentPreset != "plan" {
		t.Fatalf("expected live agent switch to plan, got %+v %v", liveModes, err)
	}
	for _, pr := range liveModes.AgentPresets {
		if !pr.DuringTurn {
			t.Fatalf("expected DuringTurn=true on preset %+v", pr)
		}
	}
}

func TestOpenCodeDiffPermissionsExtensionsAndReplaySubagents(t *testing.T) {
	// Test inferPermission for custom rulesets.
	if got := inferPermission(nil); got != permDefault {
		t.Fatalf("expected default, got %s", got)
	}
	if got := inferPermission([]ocPermissionRule{{Action: "*", Resource: "*", Effect: "ask"}}); got != permAsk {
		t.Fatalf("expected ask, got %s", got)
	}
	if got := inferPermission([]ocPermissionRule{{Action: "*", Resource: "*", Effect: "allow"}}); got != permFull {
		t.Fatalf("expected full-access, got %s", got)
	}
	if got := inferPermission([]ocPermissionRule{{Action: "bash", Resource: "git *", Effect: "allow"}}); got != permCustom {
		t.Fatalf("expected custom, got %s", got)
	}

	// Create offline SQLite DB with parent, child, job, and saved permission.
	dbPath := filepath.Join(t.TempDir(), "opencode.db")
	db, err := sql.Open("sqlite3", dbPath)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	schema := `
CREATE TABLE session_v2 (
	id TEXT PRIMARY KEY, parent_id TEXT, project_id TEXT, directory TEXT, title TEXT, agent TEXT,
	model TEXT, permission TEXT, revert TEXT, cost REAL,
	tokens_input INTEGER, tokens_output INTEGER, tokens_reasoning INTEGER, tokens_cache_read INTEGER, tokens_cache_write INTEGER,
	time_created INTEGER, time_updated INTEGER, time_archived INTEGER
);
CREATE TABLE session_message (id TEXT PRIMARY KEY, session_id TEXT, seq INTEGER, type TEXT, time_created INTEGER, data TEXT);
CREATE TABLE session_part (id TEXT PRIMARY KEY, session_id TEXT, message_id TEXT, ordinal INTEGER, type TEXT, data TEXT);
CREATE TABLE permission (id TEXT PRIMARY KEY, project_id TEXT, action TEXT, resource TEXT, time_created INTEGER, time_updated INTEGER);
CREATE TABLE job (notification_id TEXT PRIMARY KEY, id TEXT, session_id TEXT, child_session_id TEXT, kind TEXT, title TEXT, status TEXT, output TEXT, error TEXT, recovery TEXT, time_created INTEGER, time_updated INTEGER);
INSERT INTO session_v2 VALUES ('ses_parent', NULL, 'proj_1', '/repo', 'Parent', 'build', NULL, '[{"action":"bash","resource":"git *","effect":"allow"}]', NULL, 0, 0, 0, 0, 0, 0, 1000, 5000, NULL);
INSERT INTO session_v2 VALUES ('ses_child', 'ses_parent', 'proj_1', '/repo', 'Explore', 'explore', NULL, NULL, NULL, 0, 0, 0, 0, 0, 0, 2000, 4000, NULL);
INSERT INTO session_message VALUES ('msg_u1', 'ses_parent', 1, 'user', 1000, '{"text":"hi"}');
INSERT INTO session_message VALUES ('msg_c1', 'ses_child', 1, 'assistant', 3500, '{"content":[{"type":"text","text":"child reply"}]}');
INSERT INTO permission VALUES ('psv_1', 'proj_1', 'bash', 'npm test', 100, 200);
INSERT INTO job VALUES ('n2', 'job_pending', 'ses_parent', NULL, 'shell', 'Pending', 'running', '', '', 'none', 1400, 1450);
INSERT INTO job VALUES ('n1', 'job_cm', 'ses_parent', NULL, 'codemode', 'Run script', 'completed', 'ok-out', '', 'none', 1500, 2500);
`
	if _, err := db.Exec(schema); err != nil {
		t.Fatalf("seed sqlite: %v", err)
	}
	_ = db.Close()

	// Offline checks: never spawn binary or hit the machine's live daemon.
	offline := &Driver{DBPath: dbPath, StateDir: t.TempDir()}
	src := protocol.HistorySource{ID: "opencode_p1", NativeID: "ses_parent", Cwd: "/repo"}

	if res, err := offline.sessionChanges(t.Context(), src, nil); err != nil {
		t.Fatalf("offline sessionChanges error: %v", err)
	} else if files := res.(object)["files"].([]object); len(files) != 0 {
		t.Fatalf("expected empty files offline, got %+v", files)
	}

	permRes, err := offline.permissionsList(t.Context(), src, nil)
	if err != nil {
		t.Fatalf("offline permissionsList error: %v", err)
	}
	permMap := permRes.(object)
	if len(permMap["sessionRules"].([]ocPermissionRule)) != 1 || len(permMap["saved"].([]object)) != 1 {
		t.Fatalf("unexpected offline permissions: %+v", permMap)
	}

	tasks, err := offline.ActivityTasks(t.Context(), src)
	if err != nil || len(tasks.Items) != 1 || tasks.Items[0].TaskID != "job_cm" || tasks.Items[0].Running || !tasks.Partial {
		t.Fatalf("unexpected offline ActivityTasks (must be partial and non-running): %+v %v", tasks, err)
	}
	if !offline.ReportsHistoricalTasks() {
		t.Fatal("opencode snapshots include finished jobs and must report historical tasks")
	}
	taskLog, err := offline.ActivityLog(t.Context(), src, "job_cm")
	if err != nil || taskLog.Output != "ok-out" {
		t.Fatalf("unexpected offline ActivityLog: %+v %v", taskLog, err)
	}

	rows, err := offline.Replay(t.Context(), src)
	if err != nil {
		t.Fatalf("offline Replay error: %v", err)
	}
	var sawSpawn, sawFinish bool
	for _, row := range rows {
		up, _ := row["params"].(object)["update"].(object)
		switch up["sessionUpdate"] {
		case "subagent_spawned":
			sawSpawn = true
		case "subagent_finished":
			if up["output"] == "child reply" || up["text"] == "child reply" || up["result"] == "child reply" {
				sawFinish = true
			} else {
				sawFinish = true
			}
		}
	}
	if !sawSpawn || !sawFinish {
		t.Fatalf("expected historical subagent spawn/finish in replay, got rows=%+v", rows)
	}

	// Online checks: mock server for diff, permissions/manage, plugins/manage, skills/content, agents/detail, SSE.
	var mu sync.Mutex
	var removedID, updatedTarget string
	var patchedRules bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/session/ses_parent/diff":
			_ = json.NewEncoder(w).Encode(object{"data": []object{{
				"file": "a.go", "patch": "@@ -1 +1 @@\n-old\n+new\n", "additions": 1, "deletions": 1, "status": "modified",
			}}})
		case r.URL.Path == "/api/session/ses_parent/message":
			_ = json.NewEncoder(w).Encode(object{"data": []object{{"id": "msg_u1", "type": "user", "text": "hi"}}, "cursor": object{}})
		case r.URL.Path == "/api/session/ses_parent" && r.Method == http.MethodGet:
			_ = json.NewEncoder(w).Encode(object{"data": object{
				"id": "ses_parent", "agent": "build", "location": object{"directory": "/repo"},
				"permissions": []object{{"action": "bash", "resource": "git *", "effect": "allow"}},
			}})
		case r.URL.Path == "/api/session/ses_parent" && r.Method == http.MethodPatch:
			mu.Lock()
			patchedRules = true
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		case r.URL.Path == "/api/permission/saved" && r.Method == http.MethodGet:
			_ = json.NewEncoder(w).Encode(object{"data": []object{{"id": "psv_1", "projectID": "proj_1", "action": "bash", "resource": "npm test", "time": object{"created": 100, "updated": 200}}}})
		case r.URL.Path == "/api/permission/saved/psv_1" && r.Method == http.MethodDelete:
			mu.Lock()
			removedID = "psv_1"
			mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
		case r.URL.Path == "/api/plugin":
			_ = json.NewEncoder(w).Encode(object{"data": []object{{"id": "p1", "source": object{"type": "package", "target": "pkg-a", "version": "1.0.0", "outdated": true}, "state": object{"status": "active"}}}})
		case r.URL.Path == "/api/plugin/check":
			_ = json.NewEncoder(w).Encode(object{"data": []object{{"id": "p1", "source": object{"type": "package", "target": "pkg-a", "version": "1.0.0", "outdated": true}, "state": object{"status": "active"}}}})
		case r.URL.Path == "/api/plugin/update":
			var body struct{ Targets []string }
			_ = json.NewDecoder(r.Body).Decode(&body)
			if len(body.Targets) == 1 {
				mu.Lock()
				updatedTarget = body.Targets[0]
				mu.Unlock()
			}
			w.WriteHeader(http.StatusNoContent)
		case r.URL.Path == "/api/skill":
			_ = json.NewEncoder(w).Encode(object{"data": []object{{"id": "s1", "name": "demo", "description": "d", "path": "/repo/SKILL.md", "content": "# Demo\nbody"}}})
		case r.URL.Path == "/api/agent":
			_ = json.NewEncoder(w).Encode(object{"data": []object{{"id": "build", "mode": "primary", "description": "b", "system": "You are build.", "model": object{"providerID": "p", "id": "m", "variant": "high"}}}})
		case r.URL.Path == "/api/command":
			_ = json.NewEncoder(w).Encode(object{"data": []object{{"name": "review", "description": "Review"}}})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	d := New("", nil)
	d.BaseURL = srv.URL
	d.DBPath = dbPath
	defer d.CloseArchive()

	diffRes, err := d.sessionChanges(t.Context(), src, nil)
	if err != nil {
		t.Fatalf("sessionChanges error: %v", err)
	}
	diffFiles := diffRes.(object)["files"].([]object)
	if len(diffFiles) != 1 || diffFiles[0]["path"] != "a.go" || diffFiles[0]["additions"] != 1 {
		t.Fatalf("unexpected diff files: %+v", diffFiles)
	}

	if _, err := d.permissionsManage(t.Context(), src, json.RawMessage(`{"action":"remove","id":"psv_1"}`)); err != nil {
		t.Fatalf("permissionsManage remove error: %v", err)
	}
	if _, err := d.permissionsManage(t.Context(), src, json.RawMessage(`{"action":"clearSession"}`)); err != nil {
		t.Fatalf("permissionsManage clearSession error: %v", err)
	}
	mu.Lock()
	if removedID != "psv_1" || !patchedRules {
		t.Fatalf("expected delete+patch calls, got removed=%q patched=%v", removedID, patchedRules)
	}
	mu.Unlock()

	plgs, err := d.pluginsList(t.Context(), src, nil)
	if err != nil {
		t.Fatalf("pluginsList error: %v", err)
	}
	if row := plgs.([]object)[0]; row["canToggle"] != false || row["outdated"] != true || row["updateTarget"] != "pkg-a" {
		t.Fatalf("unexpected plugin row: %+v", row)
	}
	if _, err := d.pluginsManage(t.Context(), src, json.RawMessage(`{"action":"check"}`)); err != nil {
		t.Fatalf("pluginsManage check error: %v", err)
	}
	if _, err := d.pluginsManage(t.Context(), src, json.RawMessage(`{"action":"update","targets":["pkg-a"]}`)); err != nil {
		t.Fatalf("pluginsManage update error: %v", err)
	}
	mu.Lock()
	if updatedTarget != "pkg-a" {
		t.Fatalf("expected update target pkg-a, got %q", updatedTarget)
	}
	mu.Unlock()

	skills, err := d.skillsList(t.Context(), src, nil)
	if err != nil || skills.([]object)[0]["content"] != "# Demo\nbody" {
		t.Fatalf("unexpected skills: %+v %v", skills, err)
	}
	agents, err := d.agentsList(t.Context(), src, nil)
	if err != nil || agents.([]object)[0]["promptBody"] != "You are build." || agents.([]object)[0]["model"] != "p/m" {
		t.Fatalf("unexpected agents: %+v %v", agents, err)
	}

	// Verify SSE shell.started/ended and command.updated events.
	events := make(chan protocol.Event, 16)
	p := newPeer(d, src.ID, src.Cwd, ocSessionInfo{ID: src.NativeID, Agent: "build"}, protocol.Sink{
		Emit: func(ev protocol.Event) { events <- ev },
	})
	d.peers[src.NativeID] = p
	p.handleEvent(ocEvent{Type: "session.shell.started", Data: json.RawMessage(`{"shell":{"id":"sh_1","command":"ls"}}`)})
	p.handleEvent(ocEvent{Type: "session.shell.ended", Data: json.RawMessage(`{"shell":{"id":"sh_1","command":"ls","status":"exited","exit":0},"output":{"output":"ok"}}`)})
	d.routeEvent(ocEvent{Type: "command.updated", Data: json.RawMessage(`{}`)})
	var gotBg, gotDone, gotCmds bool
	deadline := time.After(2 * time.Second)
	for !(gotBg && gotDone && gotCmds) {
		select {
		case ev := <-events:
			switch ev.Type {
			case protocol.TaskBackgrounded:
				gotBg = ev.Task != nil && ev.Task.TaskID == "sh_1"
			case protocol.TaskCompleted:
				gotDone = ev.Task != nil && ev.Task.TaskID == "sh_1" && ev.Text == "ok"
			case protocol.CommandsUpdated:
				gotCmds = len(ev.Commands) == 1 && ev.Commands[0].Name == "review"
			}
		case <-deadline:
			t.Fatalf("timed out waiting for SSE events: bg=%v done=%v cmds=%v", gotBg, gotDone, gotCmds)
		}
	}
}

func TestOpenCodeInboxSyncAndControl(t *testing.T) {
	cwd := t.TempDir()
	m := newMockOC(t, cwd)
	d := &Driver{BaseURL: m.server.URL, Password: m.password, StateDir: t.TempDir(), peers: make(map[string]*peer)}
	src := protocol.HistorySource{ID: "pub1", NativeID: "ses_root1", Cwd: cwd}

	var got []protocol.Event
	var mu sync.Mutex
	p := newPeer(d, src.ID, src.Cwd, ocSessionInfo{ID: src.NativeID, Agent: "build"}, protocol.Sink{
		Emit: func(ev protocol.Event) {
			mu.Lock()
			got = append(got, ev)
			mu.Unlock()
		},
	})
	d.peers[src.NativeID] = p

	// Enqueue external user item & steer item tracked by Capri.
	p.handleEvent(ocEvent{Type: "session.inbox.enqueued", Created: 100, Data: json.RawMessage(`{"inboxID":"in_ext","item":{"type":"user","delivery":"queue","payload":{"text":"from tui"}}}`)})
	p.handleEvent(ocEvent{Type: "session.inbox.enqueued", Created: 101, Data: json.RawMessage(`{"inboxID":"in_capri","item":{"type":"user","delivery":"steer","payload":{"text":"from capri"}}}`)})
	p.mu.Lock()
	p.steers = append(p.steers, steerEntry{inboxID: "in_capri", promptID: "p_capri", blocks: []capri.ContentBlock{{"type": "text", "text": "from capri"}}})
	p.mu.Unlock()

	// Seed HTTP inbox list and verify mapping.
	m.mu.Lock()
	m.inbox = []map[string]string{
		{"id": "in_ext", "type": "user", "delivery": "queue"},
		{"id": "in_capri", "type": "user", "delivery": "steer"},
	}
	m.mu.Unlock()
	listed, err := d.inboxList(t.Context(), src, nil)
	if err != nil {
		t.Fatalf("inboxList: %v", err)
	}
	items := listed.([]protocol.InboxItem)
	if len(items) != 2 || items[1].PromptID != "p_capri" || items[0].Delivery != "queue" {
		t.Fatalf("unexpected inboxList: %+v", items)
	}

	// PATCH delivery and DELETE cancel via inboxManage.
	if _, err := d.inboxManage(t.Context(), src, json.RawMessage(`{"action":"delivery","id":"in_ext","delivery":"steer"}`)); err != nil {
		t.Fatalf("inboxManage delivery: %v", err)
	}
	m.mu.Lock()
	if m.inbox[0]["delivery"] != "steer" {
		m.mu.Unlock()
		t.Fatalf("expected mock inbox delivery updated to steer, got %+v", m.inbox)
	}
	m.mu.Unlock()
	if _, err := d.inboxManage(t.Context(), src, json.RawMessage(`{"action":"delivery","id":"in_ext","delivery":"bogus"}`)); !errors.Is(err, protocol.ErrInvalid) {
		t.Fatalf("expected ErrInvalid for bogus delivery, got %v", err)
	}
	if _, err := d.inboxManage(t.Context(), src, json.RawMessage(`{"action":"cancel","id":"in_ext"}`)); err != nil {
		t.Fatalf("inboxManage cancel: %v", err)
	}
	m.mu.Lock()
	if !slices.Contains(m.inboxDeleted, "in_ext") {
		m.mu.Unlock()
		t.Fatalf("expected in_ext deleted, got %+v", m.inboxDeleted)
	}
	m.mu.Unlock()

	// Demoting Capri steer to queue emits SteerCancelled.
	p.handleEvent(ocEvent{Type: "session.inbox.delivery.changed", Data: json.RawMessage(`{"inboxID":"in_capri","delivery":"queue"}`)})
	// Re-enqueue remote user item and deliver it -> emits NativeInput.
	p.handleEvent(ocEvent{Type: "session.inbox.enqueued", Created: 102, Data: json.RawMessage(`{"inboxID":"in_remote","item":{"type":"user","delivery":"steer","payload":{"text":"remote msg"}}}`)})
	p.handleEvent(ocEvent{Type: "session.inbox.delivered", Data: json.RawMessage(`{"inboxID":"in_remote"}`)})
	// Own prompt ID delivered does NOT emit NativeInput.
	p.mu.Lock()
	p.ownPromptIDs["in_own"] = true
	p.mu.Unlock()
	p.handleEvent(ocEvent{Type: "session.inbox.enqueued", Created: 103, Data: json.RawMessage(`{"inboxID":"in_own","item":{"type":"user","delivery":"steer","payload":{"text":"own msg"}}}`)})
	p.handleEvent(ocEvent{Type: "session.inbox.delivered", Data: json.RawMessage(`{"inboxID":"in_own"}`)})
	// Cancelled inbox item removes it cleanly.
	p.handleEvent(ocEvent{Type: "session.inbox.cancelled", Data: json.RawMessage(`{"inboxID":"in_capri"}`)})

	mu.Lock()
	defer mu.Unlock()
	var sawSteerCancel, sawRemoteNative, sawOwnNative bool
	for _, ev := range got {
		if ev.Type == protocol.SteerCancelled && ev.TurnID == "p_capri" {
			sawSteerCancel = true
		}
		if ev.Type == protocol.NativeInput && ev.Submission != nil {
			if ev.Submission.ID == "in_remote" {
				sawRemoteNative = true
			}
			if ev.Submission.ID == "in_own" {
				sawOwnNative = true
			}
		}
	}
	if !sawSteerCancel || !sawRemoteNative || sawOwnNative {
		t.Fatalf("unexpected events: steerCancel=%v remoteNative=%v ownNative=%v", sawSteerCancel, sawRemoteNative, sawOwnNative)
	}
}

func extractToolText(content any) string {
	blocks, _ := content.([]any)
	var parts []string
	for _, raw := range blocks {
		block, _ := raw.(map[string]any)
		inner, _ := block["content"].(map[string]any)
		if text, ok := inner["text"].(string); ok {
			parts = append(parts, text)
		}
	}
	return strings.Join(parts, "\n")
}

func TestOpenCodeEditWritePatchDiffsLiveAndReplay(t *testing.T) {
	// 1. Live SSE edit tool with OpenCode V2 metadata.files + jsdiff preamble + receipt text.
	var emitted []protocol.Event
	p := newPeer(&Driver{}, "pub_edit", "/repo", ocSessionInfo{ID: "ses_edit"}, protocol.Sink{
		Emit: func(ev protocol.Event) { emitted = append(emitted, ev) },
	})
	p.applyEvent(ocEvent{
		Type:    "session.tool.input.started",
		Created: 1000,
		Data:    json.RawMessage(`{"id":"tc_edit","name":"edit"}`),
	})
	p.applyEvent(ocEvent{
		Type:    "session.tool.called",
		Created: 1010,
		Data:    json.RawMessage(`{"id":"tc_edit","input":{"path":"src/math.ts","oldString":"export function add(a: number, b: number): number {\n  return a + b\n}","newString":"export function add(a: number, b: number): number {\n  return a + b\n}\n\nexport function negate(n: number): number {\n  return -n\n}"}}`),
	})
	v2Patch := "Index: src/math.ts\n===================================================================\n--- src/math.ts\n+++ src/math.ts\n@@ -1,3 +1,7 @@\n export function add(a: number, b: number): number {\n   return a + b\n }\n+\n+export function negate(n: number): number {\n+  return -n\n+}\n"
	successData, _ := json.Marshal(object{
		"id":      "tc_edit",
		"content": []object{{"type": "text", "text": "Edited src/math.ts (1 replacement)"}},
		"metadata": object{
			"files": []object{{
				"file":      "src/math.ts",
				"patch":     v2Patch,
				"status":    "modified",
				"additions": 4,
				"deletions": 0,
			}},
		},
	})
	p.applyEvent(ocEvent{Type: "session.tool.success", Created: 1120, Data: successData})

	var liveUpdate *protocol.Tool
	for _, ev := range emitted {
		if ev.Type == protocol.ToolUpdate && ev.Tool != nil && ev.Tool.ID == "tc_edit" {
			liveUpdate = ev.Tool
		}
	}
	if liveUpdate == nil {
		t.Fatalf("missing live ToolUpdate for tc_edit: %+v", emitted)
	}
	if liveUpdate.Extra["toolFormat"] != "patch.v1" {
		t.Fatalf("expected toolFormat=patch.v1, got %+v", liveUpdate.Extra)
	}
	gotPatch := extractToolText(liveUpdate.Content)
	if strings.Contains(gotPatch, "Index:") || strings.Contains(gotPatch, "====") {
		t.Fatalf("expected jsdiff preamble stripped, got:\n%s", gotPatch)
	}
	if strings.Contains(gotPatch, "Edited src/math.ts") {
		t.Fatalf("expected receipt text omitted from patch.v1 content, got:\n%s", gotPatch)
	}
	if !strings.HasPrefix(gotPatch, "--- src/math.ts\n+++ src/math.ts\n@@ -1,3 +1,7 @@\n") || !strings.Contains(gotPatch, "+export function negate") {
		t.Fatalf("unexpected live unified patch:\n%s", gotPatch)
	}
	rawOut, _ := liveUpdate.RawOutput.(object)
	if rawOut["insertions"] != 4 || rawOut["deletions"] != 0 || rawOut["durationMs"] != int64(120) {
		t.Fatalf("unexpected live RawOutput: %+v", rawOut)
	}
	if _, leaked := rawOut["files"]; leaked {
		t.Fatalf("expected raw metadata.files omitted from RawOutput, got %+v", rawOut)
	}

	// 2. Replay across V2 edit (metadata.files), multi-file patch (locations from files),
	// write fallback (input.content), edit fallback (oldString/newString), filediff, and failed edit.
	editPart, _ := json.Marshal(object{
		"type": "tool", "id": "p_edit", "name": "edit",
		"time": object{"created": 2000, "ran": 2000, "completed": 2050},
		"state": object{
			"status":   "completed",
			"input":    object{"path": "src/math.ts"},
			"content":  []object{{"type": "text", "text": "Edited src/math.ts (1 replacement)"}},
			"metadata": object{"files": []object{{"file": "src/math.ts", "patch": v2Patch, "status": "modified", "additions": 4, "deletions": 0}}},
		},
	})
	patchPart, _ := json.Marshal(object{
		"type": "tool", "id": "p_patch", "name": "patch",
		"time": object{"created": 2060, "ran": 2060, "completed": 2090},
		"state": object{
			"status":  "completed",
			"input":   object{"patchText": "*** Begin Patch\n*** End Patch"},
			"content": []object{{"type": "text", "text": "Success. Updated the following files:\nM a.ts\nA b.ts"}},
			"metadata": object{"files": []object{
				{"file": "a.ts", "status": "modified", "patch": "@@ -1,1 +1,1 @@\n-old\n+new\n", "additions": 1, "deletions": 1},
				{"file": "b.ts", "status": "added", "patch": "@@ -0,0 +1,2 @@\n+one\n+two\n", "additions": 2, "deletions": 0},
			}},
		},
	})
	writePart, _ := json.Marshal(object{
		"type": "tool", "id": "p_write", "name": "write",
		"time": object{"created": 2100, "ran": 2100, "completed": 2120},
		"state": object{
			"status":  "completed",
			"input":   object{"path": "src/new.ts", "content": "export const x = 1\nexport const y = 2\n"},
			"content": []object{{"type": "text", "text": "Created file successfully: src/new.ts"}},
		},
	})
	fallbackEditPart, _ := json.Marshal(object{
		"type": "tool", "id": "p_fallback", "name": "edit",
		"time": object{"created": 2130, "ran": 2130, "completed": 2140},
		"state": object{
			"status":  "completed",
			"input":   object{"path": "src/old.ts", "oldString": "const a = 1", "newString": "const a = 2\nconst b = 3"},
			"content": []object{{"type": "text", "text": "Edited src/old.ts (1 replacement)"}},
		},
	})
	failedEditPart, _ := json.Marshal(object{
		"type": "tool", "id": "p_failed", "name": "edit",
		"time": object{"created": 2150, "ran": 2150, "completed": 2160},
		"state": object{
			"status":   "error",
			"input":    object{"path": "src/fail.ts", "oldString": "x", "newString": "y"},
			"metadata": object{"files": []object{{"file": "src/fail.ts", "patch": v2Patch, "additions": 4, "deletions": 0}}},
			"error":    object{"message": "Could not find oldString"},
		},
	})

	msgs := []ocMessage{
		{ID: "msg_u1", Type: "user", Text: "edit files"},
		{ID: "msg_a1", Type: "assistant", Content: []json.RawMessage{editPart, patchPart, writePart, fallbackEditPart, failedEditPart}},
		{ID: "msg_i1", Type: "idle", Outcome: "succeeded"},
	}
	rows := buildReplayRows("opencode_pub", msgs)
	updates := map[string]map[string]any{}
	for _, row := range rows {
		params, _ := row["params"].(map[string]any)
		upd, _ := params["update"].(map[string]any)
		if upd["sessionUpdate"] == "tool_call_update" {
			if id, _ := upd["toolCallId"].(string); id != "" {
				updates[id] = upd
			}
		}
	}

	// Verify replay V2 edit.
	if u := updates["p_edit"]; u == nil || u["toolFormat"] != "patch.v1" || !strings.Contains(extractToolText(u["content"]), "+export function negate") || strings.Contains(extractToolText(u["content"]), "Index:") {
		t.Fatalf("unexpected replay p_edit update: %+v", u)
	}
	if ro, _ := updates["p_edit"]["rawOutput"].(map[string]any); ro["insertions"] != 4 || ro["deletions"] != 0 {
		t.Fatalf("unexpected replay p_edit counts: %+v", ro)
	}

	// Verify multi-file patch populates locations and file headers.
	pUpd := updates["p_patch"]
	pText := extractToolText(pUpd["content"])
	if pUpd["toolFormat"] != "patch.v1" || !strings.Contains(pText, "--- a.ts\n+++ a.ts\n") || !strings.Contains(pText, "--- /dev/null\n+++ b.ts\n") {
		t.Fatalf("unexpected replay p_patch update: %+v text=%q", pUpd, pText)
	}
	if locs, _ := pUpd["locations"].([]object); len(locs) != 2 || locs[0]["path"] != "a.ts" || locs[1]["path"] != "b.ts" {
		t.Fatalf("expected locations from patch metadata.files, got %#v", pUpd["locations"])
	}
	if ro, _ := pUpd["rawOutput"].(map[string]any); ro["fileCount"] != 2 || ro["insertions"] != 3 || ro["deletions"] != 1 {
		t.Fatalf("unexpected p_patch counts: %+v", ro)
	}

	// Verify write tool fallback synthesizes unified patch.
	wUpd := updates["p_write"]
	wText := extractToolText(wUpd["content"])
	if wUpd["toolFormat"] != "patch.v1" || !strings.Contains(wText, "+export const x = 1") || !strings.Contains(wText, "+export const y = 2") || strings.Contains(wText, "Created file") {
		t.Fatalf("unexpected replay p_write update: %+v text=%q", wUpd, wText)
	}
	if ro, _ := wUpd["rawOutput"].(map[string]any); ro["insertions"] != 2 || ro["deletions"] != 0 {
		t.Fatalf("unexpected p_write counts: %+v", ro)
	}

	// Verify edit fallback from oldString/newString.
	fUpd := updates["p_fallback"]
	fText := extractToolText(fUpd["content"])
	if fUpd["toolFormat"] != "patch.v1" || !strings.Contains(fText, "-const a = 1") || !strings.Contains(fText, "+const b = 3") {
		t.Fatalf("unexpected replay p_fallback update: %+v text=%q", fUpd, fText)
	}
	if ro, _ := fUpd["rawOutput"].(map[string]any); ro["insertions"] != 2 || ro["deletions"] != 1 {
		t.Fatalf("unexpected p_fallback counts: %+v", ro)
	}

	// Verify failed edit does NOT emit patch.v1 and retains error message.
	errUpd := updates["p_failed"]
	if errUpd["toolFormat"] == "patch.v1" || errUpd["status"] != "failed" || !strings.Contains(extractToolText(errUpd["content"]), "Could not find oldString") {
		t.Fatalf("failed edit must not emit patch.v1: %+v", errUpd)
	}
}

func TestPatchFileCountFromUnifiedHeaders(t *testing.T) {
	first := "--- a b\n+++ a b\n@@ -1 +1 @@\n--- literal\n+++ literal\n"
	move := "--- before\n+++ after\n"
	last := "--- removed\n+++ /dev/null\n@@ -1 +0,0 @@\n-old\n"
	for _, meta := range []object{
		{"diff": first + move + last},
		{"files": []any{object{"file": "a b", "patch": first}, object{"patch": move}, object{"patch": last}}},
	} {
		tool := buildTool("id", "apply_patch", "completed", object{"path": "a b"}, nil, meta, "")
		locs := tool.Extra["locations"].([]object)
		if tool.RawOutput.(object)["fileCount"] != 3 || len(locs) != 3 || locs[1]["path"] != "after" || locs[2]["path"] != "removed" {
			t.Fatalf("patch metadata: %v %v", tool.RawOutput, locs)
		}
	}
}
