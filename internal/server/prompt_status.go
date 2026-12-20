package server

import (
	"encoding/json"
	"net/http"
	"strings"
)

type promptReceipt struct {
	OK        bool   `json:"ok"`
	SessionID string `json:"sessionId"`
	PromptID  string `json:"promptId"`
}

func (store *idemStore) acceptedPrompt(scope, sessionID, promptID string) bool {
	if scope == "" || scope == idemScopeDirect {
		scope = "root"
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	entry := store.entries[idemKey{HostID: store.hostID, Scope: scope, Key: promptID}]
	if entry == nil || entry.State != idemRunning && store.nowTime().Sub(entry.At) >= store.ttl {
		return false
	}
	result := entry.outcomeLocked()
	var receipt promptReceipt
	return result.lookup == idemReplay && result.status == http.StatusOK &&
		json.Unmarshal(result.body, &receipt) == nil && receipt.OK &&
		receipt.SessionID == sessionID && receipt.PromptID == promptID
}

func (s *Server) handlePromptStatus(w http.ResponseWriter, r *http.Request) {
	var target promptReceipt
	scope := strings.TrimSpace(r.Header.Get(idemHeaderScope))
	if strings.HasPrefix(scope, "guest:") {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	if readJSON(r, &target) != nil || target.SessionID == "" || !validIdemToken(target.PromptID, idemKeyMaxLen) ||
		r.Header.Get(idemHeaderKey) != target.PromptID+":status" {
		http.Error(w, "invalid prompt identity", http.StatusBadRequest)
		return
	}
	state := "unknown"
	if s.idem != nil && s.idem.acceptedPrompt(scope, target.SessionID, target.PromptID) {
		state = "accepted"
		if session := s.bridge.SessionStateOf(target.SessionID); session != nil && session.LastPromptID == target.PromptID {
			state = "finished"
		} else if queue := s.bridge.QueueStatus(target.SessionID); queue["runningPromptId"] == target.PromptID || queue["running_prompt_id"] == target.PromptID {
			state = "running"
		}
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, map[string]any{
		"ok": true, "hostId": s.cfg.HostID, "sessionId": target.SessionID, "promptId": target.PromptID, "state": state,
	})
}
