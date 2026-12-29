package server

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/config"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	"github.com/AgentsHarness/capri-host/internal/runtime"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type stubLibraryBridge struct {
	coreAPI
	archived      []capri.NativeSessionHit
	searchHits    []capri.NativeSessionHit
	bootstrapping bool
	changeErr     error
	workspaceErr  error
	workspaceData any
}

func (b *stubLibraryBridge) StreamHistory(context.Context, capri.NativeSearchRequest, func([]capri.NativeSessionHit)) ([]capri.NativeSessionHit, bool, error) {
	return b.searchHits, b.bootstrapping, nil
}

func (b *stubLibraryBridge) ArchivedSessions(context.Context, string) ([]capri.NativeSessionHit, error) {
	return b.archived, nil
}

func (b *stubLibraryBridge) ChangeArchive(context.Context, capri.ArchiveChange) (capri.NativeSessionHit, error) {
	return capri.NativeSessionHit{}, b.changeErr
}

func (b *stubLibraryBridge) WorkspaceSummaries(ctx context.Context, _ *int) (any, error) {
	if b.workspaceErr != nil {
		return nil, b.workspaceErr
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return b.workspaceData, nil
}

func TestArchivedSessionsDeduplicatesBySessionID(t *testing.T) {
	dir := t.TempDir()
	host := runtime.New(runtime.Config{Dir: dir}, minimalDriver{})
	defer host.Shutdown()
	bridge := &stubLibraryBridge{
		coreAPI: host,
		archived: []capri.NativeSessionHit{
			{SessionID: "codex_dup", RuntimeID: "codex", Cwd: dir, Summary: "", UpdatedAt: "2026-12-27T10:00:00Z"},
			{SessionID: "codex_other", RuntimeID: "codex", Cwd: dir, Summary: "Other", UpdatedAt: "2026-12-27T11:00:00Z"},
			{SessionID: "codex_dup", RuntimeID: "codex", Cwd: dir, Summary: "QA-Codex-Main", UpdatedAt: "2026-12-27T12:00:00Z"},
		},
	}
	s := New(config.Config{}, bridge)

	rec := postJSON(t, s, capri.ArchivedSessionsPath, `{"runtimeId":"codex"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	body := decodeBody(t, rec)
	rows, _ := body["result"].([]any)
	if len(rows) != 2 {
		t.Fatalf("expected 2 deduplicated archived rows, got %d: %v", len(rows), rows)
	}
	first := rows[0].(map[string]any)
	second := rows[1].(map[string]any)
	if first["sessionId"] != "codex_dup" || first["summary"] != "QA-Codex-Main" {
		t.Fatalf("first row should keep freshest codex_dup entry: %v", first)
	}
	if second["sessionId"] != "codex_other" {
		t.Fatalf("second row = %v, want codex_other", second)
	}
}

func TestChangeArchiveForkedHistoryConflictReturns409(t *testing.T) {
	dir := t.TempDir()
	host := runtime.New(runtime.Config{Dir: dir}, minimalDriver{})
	defer host.Shutdown()
	const msg = "cannot delete thread 01a2b7ca: forked history still references it"
	bridge := &stubLibraryBridge{
		coreAPI:   host,
		changeErr: &stdio.Rejection{Code: -32600, Message: msg},
	}
	s := New(config.Config{}, bridge)

	rec := postJSON(t, s, capri.ChangeArchivePath, `{"runtimeId":"codex","sessionId":"codex_parent","cwd":`+quotedPath(t, dir)+`,"action":"delete"}`)
	if rec.Code != http.StatusConflict {
		t.Fatalf("status = %d, want 409 (body=%s)", rec.Code, rec.Body.String())
	}
	body := decodeBody(t, rec)
	if body["ok"] != false || body["error"] != msg {
		t.Fatalf("unexpected conflict response: %v", body)
	}
}

func TestWorkspaceListRecentCanceledIsNot502(t *testing.T) {
	dir := t.TempDir()
	host := runtime.New(runtime.Config{Dir: dir}, minimalDriver{})
	defer host.Shutdown()
	bridge := &stubLibraryBridge{
		coreAPI:       host,
		workspaceData: []any{},
	}
	s := New(config.Config{}, bridge)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	req := httptest.NewRequest("POST", "http://127.0.0.1"+capri.RecentPath, strings.NewReader(`{"limit":50}`)).WithContext(ctx)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	s.Handler().ServeHTTP(rec, req)
	if rec.Code != statusClientClosedRequest {
		t.Fatalf("canceled workspace-list-recent status = %d, want %d (body=%s)", rec.Code, statusClientClosedRequest, rec.Body.String())
	}
}

func TestWriteAgentErrorClassifications(t *testing.T) {
	cases := []struct {
		name     string
		err      error
		wantCode int
		wantErr  string
	}{
		{
			name:     "client canceled",
			err:      context.Canceled,
			wantCode: statusClientClosedRequest,
			wantErr:  "request canceled",
		},
		{
			name:     "upstream deadline stays 502",
			err:      context.DeadlineExceeded,
			wantCode: http.StatusBadGateway,
			wantErr:  context.DeadlineExceeded.Error(),
		},
		{
			name:     "stdio rejection business error is 200 ok:false",
			err:      &stdio.Rejection{Code: -32602, Message: "sidechat unavailable"},
			wantCode: http.StatusOK,
			wantErr:  "sidechat unavailable",
		},
		{
			name:     "stdio rejection forked history conflict is 409",
			err:      &stdio.Rejection{Code: -32600, Message: "cannot delete thread x: forked history still references it"},
			wantCode: http.StatusConflict,
			wantErr:  "forked history still references it",
		},
		{
			name:     "pi compact small session HTTPError 409",
			err:      &protocol.HTTPError{Code: http.StatusConflict, Msg: "Nothing to compact (session too small)"},
			wantCode: http.StatusConflict,
			wantErr:  "Nothing to compact (session too small)",
		},
		{
			name:     "plain transport error stays 502",
			err:      errors.New("Agent 已退出"),
			wantCode: http.StatusBadGateway,
			wantErr:  "Agent 已退出",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			writeAgentError(rec, "test/method", tc.err)
			if rec.Code != tc.wantCode {
				t.Fatalf("status = %d, want %d (body=%s)", rec.Code, tc.wantCode, rec.Body.String())
			}
			body := decodeBody(t, rec)
			if body["ok"] != false || !strings.Contains(body["error"].(string), tc.wantErr) {
				t.Fatalf("unexpected body: %v", body)
			}
		})
	}
}

func TestNativeSearchReturnsBootstrappingFlag(t *testing.T) {
	dir := t.TempDir()
	host := runtime.New(runtime.Config{Dir: dir}, minimalDriver{})
	defer host.Shutdown()
	bridge := &stubLibraryBridge{
		coreAPI:       host,
		searchHits:    []capri.NativeSessionHit{},
		bootstrapping: true,
	}
	s := New(config.Config{}, bridge)

	rec := postJSON(t, s, capri.NativeSearchPath, `{"runtimeId":"grok","query":"hello"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	body := decodeBody(t, rec)
	if body["ok"] != true || body["bootstrapping"] != true {
		t.Fatalf("unexpected bootstrapping response: %v", body)
	}
}
