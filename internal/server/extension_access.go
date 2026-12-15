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
	SnakeID   string `json:"session_id"`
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
	}
	info := catalog.NativeInfo()
	if !info.Available || s.grok == nil {
		return false
	}
	caps := info.Capabilities
	if key == "" {
		return true
	}
	if strings.HasPrefix(key, "grok.") || strings.HasPrefix(key, "host.") {
		return capri.NativeExtensionAllowed(caps, key)
	}
	return caps[key]
}

func (t *extensionTarget) normalize() error {
	if t.SourceCwd != "" {
		if t.Cwd != "" && t.SourceCwd != t.Cwd {
			return protocol.ErrInvalid
		}
		t.Cwd = t.SourceCwd
	}
	if t.SnakeID != "" && t.ID != t.SnakeID || t.SourceID != "" && t.ID != t.SourceID {
		return protocol.ErrInvalid
	}
	return nil
}

func (s *Server) checkNativeTarget(t extensionTarget, key string, idle bool) error {
	if !s.nativeAllows(key) {
		return protocol.ErrUnsupported
	}
	if err := t.normalize(); err != nil {
		return err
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
		for _, field := range capri.ExtensionTargetFields() {
			if len(q[field]) > 1 {
				return protocol.ErrInvalid
			}
		}
		target := extensionTarget{ID: q.Get("sessionId"), SnakeID: q.Get("session_id"), SourceID: q.Get("sourceSessionId"),
			Runtime: q.Get("runtimeId"), Cwd: q.Get("cwd"), SourceCwd: q.Get("sourceCwd")}
		if target.Cwd != "" && target.ID == "" && target.SnakeID == "" && target.SourceID == "" {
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
	// Actions on a particular conversation always require its public ID.
	// A device setting may use the active native context when one exists.
	if target.ID == "" && sessionBoundExtension(r.URL.Path) {
		return protocol.ErrInvalid
	}
	if target.ID == "" && usesNativeContext(r.URL.Path) && len(body) > 0 {
		target.ID = s.grok.ActiveSessionID()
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
	if r.URL.Path == capri.GrokSettingsPath {
		var patch settingsUpdateBody
		if json.Unmarshal(body, &patch) == nil && patch.PermissionMode != nil && !s.nativeAllows(capri.GrokMode) {
			return protocol.ErrUnsupported
		}
	}
	return s.checkNativeTarget(target, key, false)
}

func sessionBoundExtension(path string) bool {
	switch path {
	case capri.GrokFeedbackPath, capri.GrokBtwPath, capri.GrokPlanPath, capri.GrokSchedulerDeletePath,
		capri.GrokSessionSharePath, capri.GrokSessionStatePath, capri.GrokSessionImportPath, capri.GrokSessionRepairPath,
		capri.GrokSessionRehydratePath, capri.GrokSessionUpdateMCPServersPath, capri.GrokSessionAddLocalWorkspacePath,
		capri.GrokSessionResolveWorktreeResumePath, capri.GrokGitCheckoutSessionHeadPath, capri.GrokGitWorktreeApplyPath:
		return true
	}
	return false
}

func usesNativeContext(path string) bool {
	switch path {
	case capri.GrokMCPToggleToolPath, capri.GrokPersonasPath, capri.GrokPersonasDeletePath, capri.GrokBillingPath,
		capri.GrokModeSetPath, capri.GrokModeTogglePlanPath, capri.GrokModeResetPath, capri.GrokMCPSetupPath,
		capri.GrokMCPCallPath, capri.GrokMCPAuthStatusPath, capri.GrokMCPReadResourcePath, capri.GrokHooksListPath,
		capri.GrokHooksActionPath, capri.GrokWorkflowsListPath:
		return true
	}
	return false
}
