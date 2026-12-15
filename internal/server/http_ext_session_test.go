package server

import (
	"net/http"
	"path/filepath"
	"reflect"
	"testing"

	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// http_ext_session_test.go — 会话扩展端点测试（生命周期/状态/摘要/插话）。

func TestSessionResumeValidationAndOK(t *testing.T) {
	s, _ := newFakeAgentServer(t)

	// 缺 cwd → 400。
	rec := postJSON(t, s, "/api/session-resume", `{"sessionId":"s1"}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400 (body=%s)", rec.Code, rec.Body.String())
	}
	// 缺 sessionId → 400。
	rec = postJSON(t, s, "/api/session-resume", `{"cwd":"/ws"}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400 (body=%s)", rec.Code, rec.Body.String())
	}

	// 正常：fake agent 对 session/resume 回 {} → 200 ok。
	rec = postJSON(t, s, "/api/session-resume", `{"sessionId":"s1","cwd":"/ws"}`)
	wantOK(t, rec)
}

func TestSessionCloseRequiresTarget(t *testing.T) {
	s, _ := newFakeAgentServer(t)
	id := createActiveSession(t, s)
	if rec := postJSON(t, s, capri.ClosePath, `{}`); rec.Code != 400 {
		t.Fatal(rec.Body)
	}
	wantOK(t, postJSON(t, s, capri.ClosePath, `{"sessionId":"`+id+`"}`))
}

// 以下覆盖会话域直通端点：fake agent 冒烟（200 {ok:true, result}）、必填校验
// （400）、wire 键断言（经 ACPHostFakeAgentRecordRequests 录制 host→agent 请求
// 逐键核对）、agent 侧失败降级（200 {ok:false}）。

// ── 冒烟：全部新端点 200 ok ──────────────────────────────────────────

func TestExtSessionEndpoints(t *testing.T) {
	s, _ := newFakeAgentServer(t)
	createActiveSession(t, s)

	cases := []struct {
		path string
		body string
	}{
		{capri.GrokSessionStatePath, `{"sessionId":"sess-new","cwd":"/ws"}`},
		{capri.GrokSessionImportPath, `{"sessionId":"sess-new","cwd":"/ws","state":{"summary":{"title":"t"}},"updates":[{"a":1}]}`},
		{capri.GrokSessionRepairPath, `{"sessionId":"sess-new","dryRun":true}`},
		{capri.GrokSessionUpdateMCPServersPath, `{"sessionId":"sess-new","mcpServers":[{"url":"stdio://fs"}]}`},
		{capri.GrokSessionAddLocalWorkspacePath, `{"sessionId":"sess-new","meta":{"kind":"chat"}}`},
		{capri.GrokSessionResolveWorktreeResumePath, `{"sessionId":"sess-new","cwd":"/ws"}`},
		{capri.GrokSessionRehydratePath, `{"sessionId":"sess-new","sourceCwd":"/ws","repoRoot":"/repo","worktreePath":"/wt"}`},
		{capri.GrokSessionSummariesSessionListPath, `{"workspaceDirectory":"/ws"}`},
		{"/api/session-summaries/workspace-list", `{}`},
		{"/api/session-summaries/workspace-list-recent", `{"limit":50}`},
	}
	for _, c := range cases {
		rec := postJSON(t, s, c.path, c.body)
		wantOK(t, rec)
	}
}

func TestBtwSessionIdPassthrough(t *testing.T) {
	recordPath := filepath.Join(t.TempDir(), "requests.jsonl")
	t.Setenv(ACPHostFakeAgentRecordRequests, recordPath)
	s, _ := newFakeAgentServer(t)
	createActiveSession(t, s)

	// 显式 sessionId → 透传该值（不发到活动会话）。
	params := recordedParams(t, s, recordPath, capri.GrokBtwPath,
		`{"question":"q","sessionId":"sess-B"}`, "_x.ai/btw")
	want := map[string]any{"sessionId": "sess-B", "question": "q"}
	if !reflect.DeepEqual(params, want) {
		t.Errorf("btw explicit sessionId params = %v, want %v", params, want)
	}

	if rec := postJSON(t, s, capri.GrokBtwPath, `{"question":"q"}`); rec.Code != 400 {
		t.Fatalf("missing sessionId: %d %s", rec.Code, rec.Body)
	}
}
