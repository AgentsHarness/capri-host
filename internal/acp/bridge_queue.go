package acp

// Grok edits are notifications. Reserve the observed version while the
// notification is in flight, including the gap before queue/changed. Never
// route a delayed write to a different process after an agent restart.
func (b *Bridge) notifyQueue(method string, params map[string]any) (map[string]any, error) {
	sid, _ := params[kSessionID].(string)
	id, _ := params["id"].(string)
	b.mu.Lock()
	stdin := b.stdin
	state := b.sessions[sid]
	if state == nil {
		b.mu.Unlock()
		return nil, &HTTPError{Code: 404, Msg: "会话不存在"}
	}
	if state.historyWrite || state.closing || state.unloaded || state.compact != nil {
		b.mu.Unlock()
		return nil, &HTTPError{Code: 409, Msg: "会话暂时不可编辑"}
	}
	expected, check := asInt(params["expectedVersion"])
	// Older agents may never have broadcast a queue. Legacy remove and
	// interject still forward their own native version precondition.
	reserve := check && (method == "x.ai/queue/edit" || b.queueSnapshots[sid] != nil)
	if reserve {
		version, exists := nativeQueueVersion(b.queueSnapshots[sid], id)
		_, pending := b.queueEdits[sid][id]
		if !exists || version != expected || pending {
			b.mu.Unlock()
			return nil, &HTTPError{Code: 409, Msg: "队列消息已变更、已出队或正等待确认"}
		}
		if b.queueEdits == nil {
			b.queueEdits = make(map[string]map[string]int64)
		}
		if b.queueEdits[sid] == nil {
			b.queueEdits[sid] = make(map[string]int64)
		}
		b.queueEdits[sid][id] = expected
	}
	b.mu.Unlock()
	if err := writeAgentMessage(stdin, map[string]any{kJSONRPC: "2.0", kMethod: "_" + method, kParams: params}); err != nil {
		if reserve {
			b.mu.Lock()
			if version, pending := b.queueEdits[sid][id]; pending && version == expected && b.sessions[sid] == state && b.stdin == stdin {
				delete(b.queueEdits[sid], id)
			}
			b.mu.Unlock()
		}
		return nil, err
	}
	return map[string]any{"ok": true}, nil
}

func nativeQueueVersion(snap map[string]any, id string) (int64, bool) {
	for _, key := range []string{"entries", "queue", "items"} {
		rows, _ := snap[key].([]any)
		for _, raw := range rows {
			row, _ := raw.(map[string]any)
			if row["id"] == id || row["queue_id"] == id {
				return toInt64(row["version"]), true
			}
		}
	}
	return 0, false
}
