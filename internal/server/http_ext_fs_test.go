package server

import (
	"fmt"
	"path/filepath"
	"testing"

	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// http_ext_fs_test.go — 文件系统端点测试。

func TestExtFSEndpoints(t *testing.T) {
	s, _ := newFakeAgentServer(t)
	createActiveSession(t, s)

	cases := []struct {
		path string
		body string
	}{
		{capri.GrokFSWriteFilePath, `{"path":"/ws/a.txt","content":"hi","createDirs":true}`},
		{capri.GrokFSDeleteFilePath, `{"path":"/ws/a.txt"}`},
	}
	for _, c := range cases {
		rec := postJSON(t, s, c.path, c.body)
		wantOK(t, rec)
	}
}

func TestGrokRelativePathsUseSelectedSession(t *testing.T) {
	recordPath := filepath.Join(t.TempDir(), "requests.jsonl")
	t.Setenv(ACPHostFakeAgentRecordRequests, recordPath)
	s, _ := newFakeAgentServer(t)
	id := createActiveSession(t, s)
	for _, operation := range []struct{ path, method string }{
		{capri.GrokFSListPath, "list"}, {capri.GrokFSExistsPath, "exists"},
		{capri.GrokFSReadFilePath, "read_file"}, {capri.GrokFSWriteFilePath, "write_file"},
		{capri.GrokFSDeleteFilePath, "delete_file"},
	} {
		body := fmt.Sprintf(`{"sessionId":%q,"cwd":"/ws","path":"folder/item","content":"test"}`, id)
		params := recordedParams(t, s, recordPath, operation.path, body, "_x.ai/fs/"+operation.method)
		if params["sessionId"] != id || params["path"] != "folder/item" {
			t.Errorf("%s lost the session for a relative path: %v", operation.method, params)
		}
	}
}
