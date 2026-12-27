package server

import (
	"fmt"
	"path/filepath"
	"testing"

	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func TestGrokRelativePathsUseSelectedSession(t *testing.T) {
	recordPath := filepath.Join(t.TempDir(), "requests.jsonl")
	t.Setenv(ACPHostFakeAgentRecordRequests, recordPath)
	s, _ := newFakeAgentServer(t)
	id := createActiveSession(t, s)
	body := fmt.Sprintf(`{"sessionId":%q,"cwd":"/ws","path":"folder/item"}`, id)
	params := recordedParams(t, s, recordPath, capri.GrokFSReadFilePath, body, "_x.ai/fs/read_file")
	if params["sessionId"] != id || params["path"] != "folder/item" {
		t.Errorf("read_file lost the session for a relative path: %v", params)
	}
}
