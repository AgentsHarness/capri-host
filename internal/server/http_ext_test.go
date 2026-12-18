package server

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// http_ext_test.go — x.ai 扩展直通测试公共层 + 跨域用例：
// wire 键逐键断言（TestExtWireKeys，经 fake agent
// 录制 host→agent 请求核对）、跨域校验（400）与 agent 失败降级（200
// {ok:false}）语义。域内冒烟/校验用例见各 http_ext_*_test.go。

// http_ext_test.go — 冒烟测试 x.ai 扩展直通端点（http_ext.go）。
// fake agent 对未知方法默认回 {}，因此 200 冒烟验证路由 + XaiCall 往返 +
// 应答形状 {ok:true, result}；400 用例验证必填字段校验。

// wantOK asserts a 200 {ok:true} response.
func wantOK(t *testing.T, rec *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	m := decodeBody(t, rec)
	if ok, _ := m["ok"].(bool); !ok {
		t.Fatalf("body = %s, want ok:true", rec.Body.String())
	}
	return m
}

// 用户主动重启 agent（/api/extensions/grok/restart）：杀掉旧进程、重新 boot、
// 恢复上次会话，之后 host 一切正常。host 从不自动重启 —— 这是唯一
// 的重启通道。
func TestAgentRestartEndpoint(t *testing.T) {
	s, _ := newFakeAgentServer(t)
	sid := createActiveSession(t, s)

	rec := postJSON(t, s, capri.GrokRestartPath, `{}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("agent-restart status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}

	// 新进程已 boot、会话已恢复：会话级端点照常工作。
	rec2 := postJSON(t, s, "/api/session-updates", `{"sessionId":"`+sid+`","cwd":"/ws"}`)
	if rec2.Code != http.StatusOK {
		t.Fatalf("session-updates after restart status = %d, want 200 (body=%s)", rec2.Code, rec2.Body.String())
	}
}

// ── 必填校验（400）──────────────────────────────────────────────────

func TestExtValidation(t *testing.T) {
	s, _ := newFakeAgentServer(t)

	cases := []struct {
		path string
		body string
	}{
		{capri.GrokSessionStatePath, `{}`},                                                // 缺 cwd
		{capri.GrokSessionImportPath, `{}`},                                               // 缺 cwd
		{capri.GrokSessionUpdateMCPServersPath, `{}`},                                     // 缺 mcpServers
		{capri.GrokSessionSummariesSessionListPath, `{}`},                                 // 缺 workspaceDirectory
		{"/api/session-summaries/workspace-list-recent", `{}`},                            // 缺 limit
		{capri.GrokGitWorktreeRemovePath, `{}`},                                           // 缺 worktreePath/idOrPath
		{capri.GrokGitWorktreeApplyPath, `{}`},                                            // 缺 worktreePath
		{capri.GrokGitWorktreeCreateFromWorktreePath, `{}`},                               // 缺 sourceWorktreePath/newSessionId
		{capri.GrokGitWorktreeCreateFromWorktreeSyncPath, `{"sourceWorktreePath":"/wt"}`}, // 缺 newSessionId
		{"/api/git/worktree/resume-session", `{}`},                                        // 缺 sourceCwd
		{capri.GrokGitWorktreeShowPath, `{}`},                                             // 缺 idOrPath
		{"/api/terminal/background", `{}`},                                                // 缺 terminalId
		{capri.GrokFSWriteFilePath, `{}`},                                                 // 缺 path
		{capri.GrokFSDeleteFilePath, `{}`},                                                // 缺 path
	}
	for _, c := range cases {
		rec := postJSON(t, s, c.path, c.body)
		if rec.Code != http.StatusBadRequest {
			t.Errorf("%s: status = %d, want 400 (body=%s)", c.path, rec.Code, rec.Body.String())
		}
	}
}

// ── agent 侧失败降级：200 {ok:false, error} ─────────────────────────

func TestExtErrorDegradation(t *testing.T) {
	t.Setenv(ACPHostFakeAgentErrorMethod, "_x.ai/git/worktree/remove")
	s, _ := newFakeAgentServer(t)
	createActiveSession(t, s)

	rec := postJSON(t, s, capri.GrokGitWorktreeRemovePath, `{"idOrPath":"wt"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	m := decodeBody(t, rec)
	if ok, _ := m["ok"].(bool); ok {
		t.Fatalf("body = %s, want ok:false on agent error", rec.Body.String())
	}
	if m["error"] == nil {
		t.Fatalf("body = %s, want error message", rec.Body.String())
	}
}

// ── wire 键断言（录制 host→agent 请求逐键核对）──────────────────────

// recordedParams posts the body and returns the recorded request's params
// for the given wire method (fail on missing).
func recordedParams(t *testing.T, s *Server, recordPath, path, body, method string) map[string]any {
	t.Helper()
	rec := postJSON(t, s, path, body)
	if rec.Code != http.StatusOK {
		t.Fatalf("%s status = %d, body=%s", path, rec.Code, rec.Body.String())
	}
	req := findRequest(t, readRecordedRequests(t, recordPath), method)
	params, _ := req["params"].(map[string]any)
	return params
}

func TestFixedExtensionMethods(t *testing.T) {
	recordPath := filepath.Join(t.TempDir(), "requests.jsonl")
	t.Setenv(ACPHostFakeAgentRecordRequests, recordPath)
	s, _ := newFakeAgentServer(t)
	createActiveSession(t, s)

	// 相同形状的路由共用处理器，核对实际的原生方法名和允许通过的参数。
	const input = `{"path":"/ws/file","limit":3}`
	withLimit := map[string]any{"path": "/ws/file", "limit": float64(3)}
	pathOnly := map[string]any{"path": "/ws/file"}
	for _, tc := range []struct {
		path, method string
		want         map[string]any
	}{
		{capri.GrokFSListPath, "fs/list", withLimit},
		{capri.GrokFSReadFilePath, "fs/read_file", withLimit},
		{capri.GrokFSExistsPath, "fs/exists", pathOnly},
		{capri.GrokFSDeleteFilePath, "fs/delete_file", pathOnly},
		{capri.GrokGitWorktreeDBStatsPath, "git/worktree/db/stats", map[string]any{}},
		{capri.GrokGitWorktreeDBPathPath, "git/worktree/db/path", map[string]any{}},
		{capri.GrokGitWorktreeDBRebuildPath, "git/worktree/db/rebuild", map[string]any{}},
		{capri.GrokSessionsListPath, "sessions/list", map[string]any{}},
		{capri.GrokSkillsRefreshBaselinePath, "skills/refresh-baseline", map[string]any{}},
	} {
		got := recordedParams(t, s, recordPath, tc.path, input, "_x.ai/"+tc.method)
		if !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s params = %v, want %v", tc.path, got, tc.want)
		}
	}
}

func TestGrokFeedbackTrace(t *testing.T) {
	recordPath := filepath.Join(t.TempDir(), "requests.jsonl")
	t.Setenv(ACPHostFakeAgentRecordRequests, recordPath)
	s, _ := newFakeAgentServer(t)
	createActiveSession(t, s)
	const body = `{"action":"trace","sessionId":"sess-new","cwd":"/ws","draftId":"d1","title":"Title","details":"Details","type":"bug"}`
	rec := postJSON(t, s, capri.GrokDraftsManagePath, body)
	result := wantOK(t, rec)["result"]
	want := map[string]any{"submitted": true, "outcome": "submitted", "traceUploaded": true}
	if !reflect.DeepEqual(result, want) || strings.Contains(rec.Body.String(), "one-shot-fixture") {
		t.Fatalf("unexpected feedback receipt: %v", result)
	}
	request := findRequest(t, readRecordedRequests(t, recordPath), "_x.ai/feedback/upload-trace")
	params := request["params"].(map[string]any)
	if params["sessionId"] != "sess-new" || params["intent"] != "send_this_session" {
		t.Errorf("wrong upload target: %v", params)
	}
}

func TestGrokImportIntoNewSession(t *testing.T) {
	recordPath := filepath.Join(t.TempDir(), "requests.jsonl")
	t.Setenv(ACPHostFakeAgentRecordRequests, recordPath)
	s, _ := newFakeAgentServer(t)
	createActiveSession(t, s)

	params := recordedParams(t, s, recordPath, capri.GrokSessionImportPath, `{"sessionId":"sess-new","newSessionId":"fa280236-7987-4f48-9af6-d7ea0e506548","cwd":"/ws","state":{"summary":{"title":"t"}},"updates":[{"a":1}]}`, "_x.ai/session/import")
	want := map[string]any{
		"sessionId": "fa280236-7987-4f48-9af6-d7ea0e506548", "cwd": "/ws",
		"state":   map[string]any{"summary": map[string]any{"title": "t"}},
		"updates": []any{map[string]any{"a": float64(1)}},
	}
	if !reflect.DeepEqual(params, want) {
		t.Errorf("import should target a new session: %v, want %v", params, want)
	}
}

func TestExtWireKeys(t *testing.T) {
	recordPath := filepath.Join(t.TempDir(), "requests.jsonl")
	t.Setenv(ACPHostFakeAgentRecordRequests, recordPath)
	s, _ := newFakeAgentServer(t)
	createActiveSession(t, s)

	// 会话。
	params := recordedParams(t, s, recordPath, capri.GrokSessionStatePath, `{"sessionId":"sess-new","cwd":"/ws"}`, "_x.ai/session/state")
	want := map[string]any{"sessionId": "sess-new", "cwd": "/ws"}
	if !reflect.DeepEqual(params, want) {
		t.Errorf("session/state params = %v, want %v", params, want)
	}

	params = recordedParams(t, s, recordPath, capri.GrokSessionImportPath, `{"sessionId":"sess-new","cwd":"/ws","state":{"summary":{"title":"t"}},"updates":[{"a":1}]}`, "_x.ai/session/import")
	want = map[string]any{
		"sessionId": "sess-new", "cwd": "/ws",
		"state":   map[string]any{"summary": map[string]any{"title": "t"}},
		"updates": []any{map[string]any{"a": float64(1)}},
	}
	if !reflect.DeepEqual(params, want) {
		t.Errorf("session/import params = %v, want %v", params, want)
	}
	params = recordedParams(t, s, recordPath, capri.GrokSessionRepairPath, `{"sessionId":"sess-new","dryRun":true}`, "_x.ai/session/repair")
	want = map[string]any{"sessionId": "sess-new", "dryRun": true}
	if !reflect.DeepEqual(params, want) {
		t.Errorf("session/repair params = %v, want %v", params, want)
	}

	params = recordedParams(t, s, recordPath, capri.GrokSessionUpdateMCPServersPath, `{"sessionId":"sess-new","mcpServers":[{"url":"stdio://fs"}]}`, "_x.ai/session/update_mcp_servers")
	want = map[string]any{"sessionId": "sess-new", "mcpServers": []any{map[string]any{"url": "stdio://fs"}}}
	if !reflect.DeepEqual(params, want) {
		t.Errorf("session/update_mcp_servers params = %v, want %v", params, want)
	}

	params = recordedParams(t, s, recordPath, capri.GrokSessionAddLocalWorkspacePath, `{"sessionId":"sess-new","meta":{"kind":"chat"}}`, "_x.ai/session/add_local_workspace")
	want = map[string]any{"sessionId": "sess-new", "meta": map[string]any{"kind": "chat"}}
	if !reflect.DeepEqual(params, want) {
		t.Errorf("session/add_local_workspace params = %v, want %v", params, want)
	}

	params = recordedParams(t, s, recordPath, capri.GrokSessionResolveWorktreeResumePath, `{"sessionId":"sess-new","cwd":"/ws"}`, "_x.ai/session/resolve_local_for_worktree_resume")
	want = map[string]any{"sessionId": "sess-new", "cwd": "/ws"}
	if !reflect.DeepEqual(params, want) {
		t.Errorf("session/resolve_local_for_worktree_resume params = %v, want %v", params, want)
	}

	params = recordedParams(t, s, recordPath, capri.GrokSessionRehydratePath, `{"sessionId":"sess-new","sourceCwd":"/ws","repoRoot":"/repo","worktreePath":"/wt"}`, "_x.ai/session/rehydrate")
	want = map[string]any{"sessionId": "sess-new", "sourceCwd": "/ws", "repoRoot": "/repo", "worktreePath": "/wt"}
	if !reflect.DeepEqual(params, want) {
		t.Errorf("session/rehydrate params = %v, want %v", params, want)
	}

	// Git。
	params = recordedParams(t, s, recordPath, capri.GrokGitCheckoutSessionHeadPath, `{"sessionId":"sess-new","cwd":"/ws","stashIfDirty":true}`, "_x.ai/git/checkout_session_head")
	want = map[string]any{"sessionId": "sess-new", "gitRoot": "/ws", "stashIfDirty": true}
	if !reflect.DeepEqual(params, want) {
		t.Errorf("git/checkout_session_head params = %v, want %v", params, want)
	}

	// Worktree。
	params = recordedParams(t, s, recordPath, capri.GrokGitWorktreeRemovePath, `{"idOrPath":"wt-1","force":true}`, "_x.ai/git/worktree/remove")
	want = map[string]any{"idOrPath": "wt-1", "force": true, "dryRun": false}
	if !reflect.DeepEqual(params, want) {
		t.Errorf("worktree/remove params = %v, want %v", params, want)
	}

	params = recordedParams(t, s, recordPath, capri.GrokGitWorktreeApplyPath, `{"sessionId":"sess-new","worktreePath":"/wt","mode":"merge"}`, "_x.ai/git/worktree/apply")
	want = map[string]any{"sessionId": "sess-new", "worktreePath": "/wt", "mode": "merge"}
	if !reflect.DeepEqual(params, want) {
		t.Errorf("worktree/apply params = %v, want %v", params, want)
	}

	params = recordedParams(t, s, recordPath, capri.GrokGitWorktreeCreateFromWorktreePath, `{"sourceWorktreePath":"/wt","newSessionId":"s-2","label":"fork"}`, "_x.ai/git/worktree/create_from_worktree")
	want = map[string]any{"sourceWorktreePath": "/wt", "newSessionId": "s-2", "label": "fork"}
	if !reflect.DeepEqual(params, want) {
		t.Errorf("worktree/create_from_worktree params = %v, want %v", params, want)
	}

	params = recordedParams(t, s, recordPath, capri.GrokGitWorktreeCreateFromWorktreeSyncPath, `{"sourceWorktreePath":"/wt","newSessionId":"s-2"}`, "_x.ai/git/worktree/create_from_worktree_sync")
	want = map[string]any{"sourceWorktreePath": "/wt", "newSessionId": "s-2"}
	if !reflect.DeepEqual(params, want) {
		t.Errorf("worktree/create_from_worktree_sync params = %v, want %v", params, want)
	}

	worktreeServer, _ := newFakeAgentServer(t)
	worktreeCwd := t.TempDir()
	wantOK(t, postJSON(t, worktreeServer, "/api/session", fmt.Sprintf(`{"cwd":%q}`, worktreeCwd)))
	params = recordedParams(t, worktreeServer, recordPath, "/api/git/worktree/resume-session", fmt.Sprintf(`{"sessionId":"sess-new","sourceCwd":%q,"restoreCode":true,"gitRef":"main"}`, worktreeCwd), "_x.ai/git/worktree/resume_session")
	want = map[string]any{"sessionId": "sess-new", "sourceCwd": worktreeCwd, "restoreCode": true, "gitRef": "main"}
	if !reflect.DeepEqual(params, want) {
		t.Errorf("worktree/resume_session params = %v, want %v", params, want)
	}

	params = recordedParams(t, s, recordPath, capri.GrokGitWorktreeListPath, `{"repo":"/repo","type":["linked"],"includeAll":true}`, "_x.ai/git/worktree/list")
	want = map[string]any{"repo": "/repo", "type": []any{"linked"}, "includeAll": true, "include_all": true}
	if !reflect.DeepEqual(params, want) {
		t.Errorf("worktree/list params = %v, want %v", params, want)
	}

	params = recordedParams(t, s, recordPath, capri.GrokGitWorktreeShowPath, `{"idOrPath":"wt-1"}`, "_x.ai/git/worktree/show")
	want = map[string]any{"idOrPath": "wt-1"}
	if !reflect.DeepEqual(params, want) {
		t.Errorf("worktree/show params = %v, want %v", params, want)
	}

	params = recordedParams(t, s, recordPath, capri.GrokGitWorktreeGCPath, `{"dryRun":true,"maxAge":"7d","force":true}`, "_x.ai/git/worktree/gc")
	want = map[string]any{"dryRun": true, "maxAge": "7d", "force": true}
	if !reflect.DeepEqual(params, want) {
		t.Errorf("worktree/gc params = %v, want %v", params, want)
	}

	// 技能和后台任务。
	params = recordedParams(t, s, recordPath, capri.GrokSkillsResetPath, `{"cwd":"/ws"}`, "_x.ai/skills/reset")
	want = map[string]any{"cwd": "/ws"}
	if !reflect.DeepEqual(params, want) {
		t.Errorf("skills/reset params = %v, want %v", params, want)
	}

	params = recordedParams(t, s, recordPath, capri.GrokSkillsConfigPath, `{}`, "_x.ai/skills/config")
	want = map[string]any{}
	if !reflect.DeepEqual(params, want) {
		t.Errorf("skills/config params = %v, want %v", params, want)
	}

	activityServer, _, dir := nativeHistoryServer(t)
	createActiveSessionIn(t, activityServer, dir, "grok")
	params = recordedParams(t, activityServer, recordPath, capri.TerminalBackgroundPath, `{"sessionId":"sess-new","terminalId":"t-1"}`, "_x.ai/terminal/background")
	want = map[string]any{"sessionId": "sess-new", "terminalId": "t-1"}
	if !reflect.DeepEqual(params, want) {
		t.Errorf("terminal/background params = %v, want %v", params, want)
	}

	// FS。
	params = recordedParams(t, s, recordPath, capri.GrokFSWriteFilePath, `{"path":"/ws/a.txt","content":"hi","createDirs":true}`, "_x.ai/fs/write_file")
	want = map[string]any{"path": "/ws/a.txt", "content": "hi", "createDirs": true}
	if !reflect.DeepEqual(params, want) {
		t.Errorf("fs/write_file params = %v, want %v", params, want)
	}

}

// readRecordedLines polls the fake agent's record file and returns every
// recorded JSON-RPC line (notifications or requests).
func readRecordedLines(t *testing.T, path string) []map[string]any {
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
	t.Fatalf("fake agent never recorded a line in %s", path)
	return nil
}
