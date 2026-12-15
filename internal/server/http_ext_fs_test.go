package server

import (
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
