package server

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type nativeCatalog interface{ NativeInfo() capri.RuntimeInfo }

type extensionTarget struct {
	ID        string `json:"sessionId"`
	LegacyID  string `json:"session_id"`
	Runtime   string `json:"runtimeId"`
	Cwd       string `json:"cwd"`
	SourceCwd string `json:"sourceCwd"`
	SourceID  string `json:"sourceSessionId"`
	NewID     string `json:"newSessionId"`
}

func (s *Server) nativeAllows(key string) bool {
	catalog, ok := s.bridge.(nativeCatalog)
	if !ok {
		return s.grok != nil
	} // Legacy single-backend server.
	info := catalog.NativeInfo()
	if !info.Available || s.grok == nil {
		return false
	}
	caps := info.Capabilities
	if key == "" {
		return true
	} // The legacy history handler checks the selected action.
	if key == capri.ClientResponseCap {
		enabled, declared := caps[key]
		return enabled || !declared
	}
	if key == capri.ModelCatalogCap {
		read, declared := caps[key]
		return read || !declared && caps[capri.ModelSwitch]
	}
	if strings.HasPrefix(key, "grok.") || strings.HasPrefix(key, "host.") {
		return capri.NativeExtensionAllowed(caps, key)
	}
	if key == capri.ModelSwitch || key == capri.ReasoningEffort {
		return caps[key] && caps[capri.ModelSwitch] && s.nativeAllows(capri.ModelCatalogCap)
	}
	return caps[key]
}

func (s *Server) checkNativeTarget(t extensionTarget, key string, idle bool) error {
	if !s.nativeAllows(key) {
		return protocol.ErrUnsupported
	}
	if t.ID == "" {
		t.ID = t.LegacyID
	}
	if t.ID == "" {
		t.ID = t.SourceID
	}
	if t.SourceCwd != "" {
		if t.Cwd != "" && t.SourceCwd != t.Cwd {
			return protocol.ErrInvalid
		}
		t.Cwd = t.SourceCwd
	}
	if t.LegacyID != "" && t.ID != t.LegacyID || t.SourceID != "" && t.ID != t.SourceID {
		return protocol.ErrInvalid
	}
	catalog, ok := s.bridge.(nativeCatalog)
	if !ok {
		return nil
	}
	info := catalog.NativeInfo()
	if t.Runtime != "" && t.Runtime != info.ID {
		return protocol.ErrNotFound
	}
	if t.NewID != "" && (s.managed(t.NewID) || s.bridge.HasSession(t.NewID)) {
		return protocol.ErrConflict
	}
	if t.ID == "" {
		return nil
	}
	if s.managed(t.ID) {
		return protocol.ErrUnsupported
	}
	state := s.bridge.SessionStateOf(t.ID)
	if state == nil && key == capri.GrokBilling {
		return protocol.ErrUnsupported
	}
	if !matchesCwd(state, t.Cwd) || state.RuntimeID != info.ID {
		return protocol.ErrNotFound
	}
	if idle && (state.Busy || state.AwaitingInput || state.Compacting) {
		return protocol.ErrBusy
	}
	return nil
}

func (s *Server) checkExtension(w http.ResponseWriter, r *http.Request, key string) error {
	if r.Method == http.MethodGet {
		if key == capri.GrokPlugins && (s.nativeAllows(capri.GrokSkills) || s.nativeAllows(capri.GrokHooks)) {
			key = ""
		}
		q := r.URL.Query()
		for _, field := range []string{"sessionId", "session_id", "runtimeId", "sourceSessionId", "cwd", "sourceCwd"} {
			if len(q[field]) > 1 {
				return protocol.ErrInvalid
			}
		}
		target := extensionTarget{ID: q.Get("sessionId"), LegacyID: q.Get("session_id"), SourceID: q.Get("sourceSessionId"),
			Runtime: q.Get("runtimeId"), Cwd: q.Get("cwd"), SourceCwd: q.Get("sourceCwd")}
		if target.Cwd != "" && target.ID == "" && target.LegacyID == "" && target.SourceID == "" {
			target.ID = s.grok.ActiveSessionID()
		}
		return s.checkNativeTarget(target, key, false)
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 5<<20))
	r.Body.Close()
	if err != nil {
		return protocol.ErrInvalid
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	var target extensionTarget
	if len(body) > 0 && json.Unmarshal(body, &target) != nil {
		return protocol.ErrInvalid
	}
	// Resolve aliases and the legacy active-session fallback exactly once.
	// Pin the canonical ID in the private handler's copy, after idempotency
	// has already fingerprinted the original bytes.
	if target.ID == "" {
		target.ID = target.LegacyID
	}
	if target.ID == "" {
		target.ID = target.SourceID
	}
	if target.ID == "" && sessionBoundExtension(r.URL.Path) {
		target.ID = s.grok.ActiveSessionID()
	}
	if target.ID != "" && len(body) > 0 {
		var fields map[string]json.RawMessage
		if json.Unmarshal(body, &fields) != nil || fields == nil {
			return protocol.ErrInvalid
		}
		// Go decodes struct field names case-insensitively. Re-marshaling
		// a map sorts them and can otherwise change which target wins.
		for name := range fields {
			if name != "sessionId" && strings.EqualFold(name, "sessionId") {
				delete(fields, name)
			}
		}
		fields["sessionId"], _ = json.Marshal(target.ID)
		encoded, err := json.Marshal(fields)
		if err != nil {
			return protocol.ErrInvalid
		}
		r.Body = io.NopCloser(bytes.NewReader(encoded))
	}
	idle := false
	switch r.URL.Path {
	case "/api/goal/set", "/api/goal/resume", "/api/memory-flush", "/api/memory-dream", "/api/memory-rewrite", "/api/session/config-option":
		idle = true
	case "/api/settings":
		var patch settingsUpdateBody
		if json.Unmarshal(body, &patch) == nil && patch.PermissionMode != nil && !s.nativeAllows(capri.GrokMode) {
			return protocol.ErrUnsupported
		}
	}
	return s.checkNativeTarget(target, key, idle)
}

func sessionBoundExtension(path string) bool {
	switch path {
	case "/api/feedback", "/api/mcp/toggle-tool", "/api/personas", "/api/personas/delete",
		"/api/goal/set", "/api/goal/status", "/api/goal/pause", "/api/goal/resume", "/api/goal/clear",
		"/api/btw", "/api/recap", "/api/billing", "/api/memory-list", "/api/memory-flush", "/api/memory-dream", "/api/memory-rewrite", "/api/memory-forget", "/api/memory-toggle",
		"/api/interject", "/api/task-list", "/api/subagent/list-running", "/api/session/share", "/api/session/state", "/api/session-import", "/api/session-repair", "/api/session-rehydrate", "/api/session-update-mcp-servers", "/api/session-add-local-workspace", "/api/session-resolve-worktree-resume",
		"/api/session/config-option", "/api/set-mode", "/api/toggle-plan-mode", "/api/permissions-reset", "/api/scheduler-delete",
		"/api/git/checkout-session-head", "/api/git/worktree/apply", "/api/mcp/setup", "/api/mcp/call", "/api/mcp/auth-status", "/api/mcp/read-resource", "/api/hooks/list", "/api/hooks/action", "/api/workflows/list", "/api/commands-list":
		return true
	}
	return false
}
