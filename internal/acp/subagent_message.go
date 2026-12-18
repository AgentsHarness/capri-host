package acp

import (
	"context"
	"errors"
	"maps"
	"os"
	"slices"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// Enable the optional owner-to-child channel only for Capri's ACP process.
// Keep an explicit choice in the launch environment or Grok profile.
func (b *Bridge) agentProcessEnv() []string {
	const key = "GROK_ACTIVE_AGENT_MESSAGES"
	env := b.cfg.SpawnEnv
	if _, present := os.LookupEnv(key); present || slices.ContainsFunc(env, func(entry string) bool {
		return strings.HasPrefix(entry, key+"=")
	}) {
		return env
	}
	path, err := b.ConfigTOMLPath()
	if err != nil {
		return env
	}
	config, err := readConfigTable(path)
	if err != nil {
		return env
	}
	features, _ := config["features"].(map[string]any)
	if _, set := features["active_agent_messages"]; set {
		return env
	}
	return append(slices.Clone(env), key+"=true")
}

type subagentTarget struct {
	address string
	child   string
	attempt string
}

// A native id on its own cannot address a human message. Only the live
// parent notification knows the address, not the history or running list.
func (b *Bridge) subagentTargetUpdate(parent, kind string, raw map[string]any, live bool) map[string]any {
	id := fieldText(raw, "subagent_id", "subagentId")
	child := fieldText(raw, "child_session_id", "childSessionId")
	attempt := fieldText(raw, "attempt_id", "attemptId")
	address := fieldText(raw, "agent_address", "agentAddress")
	out := raw
	if address != "" {
		out = maps.Clone(raw)
		delete(out, "agentAddress")
		delete(out, "agent_address")
	}
	if !live || parent == "" || id == "" || child == parent {
		return out
	}
	if owner := fieldText(raw, "parent_session_id", "parentSessionId"); owner != "" && owner != parent {
		return out
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	s := b.sessions[parent]
	if s == nil || s.unloaded {
		return out
	}
	if kind == "subagent_finished" {
		previous := s.messageTargets[id]
		if (attempt == "" || attempt == previous.attempt) && (child == "" || child == previous.child) {
			delete(s.messageTargets, id)
		}
	} else if address != "" && child != "" {
		if s.messageTargets == nil {
			s.messageTargets = make(map[string]subagentTarget)
		}
		s.messageTargets[id] = subagentTarget{address: address, child: child, attempt: attempt}
		out["canMessage"] = true
	} else {
		delete(s.messageTargets, id)
	}
	return out
}

func (b *Bridge) subagentTarget(parent, id string) (subagentTarget, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if s := b.sessions[parent]; s != nil && !s.unloaded {
		target, ok := s.messageTargets[id]
		return target, ok
	}
	return subagentTarget{}, false
}

func (b *Bridge) MessageActivitySubagent(ctx context.Context, src protocol.HistorySource, msg capri.SubagentMessagePayload) (map[string]any, error) {
	if len(msg.Content) != 1 {
		return nil, protocol.ErrInvalid
	}
	block, _ := msg.Content[0].(map[string]any)
	text, _ := block["text"].(string)
	if block["type"] != "text" || strings.TrimSpace(text) == "" || len(text) > 32*1024 {
		return nil, protocol.ErrInvalid
	}
	id := msg.AgentAddress
	target, ok := b.subagentTarget(src.ID, id)
	if !ok {
		return nil, protocol.ErrNotFound
	}
	agents, err := b.ActivitySubagents(ctx, src)
	if err != nil {
		return nil, err
	}
	owned := slices.ContainsFunc(agents.Items, func(row capri.ActivitySubagent) bool {
		return row.SubagentID == id && row.ChildSessionID == target.child
	})
	if current, ok := b.subagentTarget(src.ID, id); !owned || !ok || current != target {
		return nil, protocol.ErrNotFound
	}
	reply, err := b.XaiCall(ctx, "x.ai/subagent/message", map[string]any{
		kSessionID: src.ID, "agentAddress": target.address, "queue": msg.Queue,
		"content": []map[string]any{{"type": "text", "text": text}},
	})
	if err != nil {
		var rpc *RPCError
		if errors.As(err, &rpc) && rpc.Code == -32601 {
			return nil, protocol.ErrUnsupported
		}
		return nil, err
	}
	raw, _ := reply.(map[string]any)
	result, err := nativeResult(raw)
	if err != nil {
		return nil, err
	}
	switch result["kind"] {
	case "accepted":
		if receipt := fieldText(result, "messageId"); receipt != "" {
			return map[string]any{"messageId": receipt, "subagentId": id}, nil
		}
	case "rejected", "channel_closed":
		return nil, protocol.ErrNotFound
	case "not_active", "saturated", "not_accepted_before_deadline":
		return nil, protocol.ErrBusy
	case "admission_uncertain":
		return nil, errors.New("Grok 暂时无法确认投递结果，请先检查子代理活动")
	case "limit", "unsupported_content":
		return nil, protocol.ErrInvalid
	}
	return nil, protocol.ErrConflict
}
