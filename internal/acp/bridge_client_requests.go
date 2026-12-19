package acp

import (
	"cmp"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	"github.com/AgentsHarness/capri-host/internal/response"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// handleAgentRequest — minimal client: only session/request_permission is interactive.
// fs/* and terminal/* are rejected (capabilities declared false; agent should not call them).
func (b *Bridge) handleAgentRequest(id any, method string, params map[string]any) {
	switch method {
	case "session/request_permission":
		b.forwardPermission(id, method, params)
	case "fs/read_text_file", "fs/write_text_file",
		"terminal/create", "terminal/output", "terminal/wait_for_exit",
		"terminal/kill", "terminal/release":
		b.respondError(id, fmt.Sprintf("客户端未提供 %s（纯 Agent 执行模式）", method), -32601)
	default:
		b.respondError(id, fmt.Sprintf("客户端不支持方法 %s", method), -32601)
	}
}

func (b *Bridge) forwardPermission(id any, method string, params map[string]any) {
	b.forwardInteraction(id, method, params, "permission")
}

func (b *Bridge) forwardXaiRequest(id any, method string, params map[string]any) {
	kind := map[string]string{methodAskUserQuestion: "question", "x.ai/exit_plan_mode": "plan", "x.ai/diff_review": "diff_review", "x.ai/folder_trust/request": "folder_trust", "x.ai/mcp/elicit": "mcp_elicit"}[method]
	if kind == "question" {
		if questions, _ := params["questions"].([]any); len(questions) > 1 {
			kind = "questions"
		}
	}
	b.forwardInteraction(id, method, params, kind)
}

func (cr *clientRequest) pending(id string) PendingReq {
	return PendingReq{RequestID: id, SessionID: cr.SessionID, Method: cr.Method, Params: cr.Params, PermissionMeta: cr.isPermission,
		InteractionKind: cr.kind, ReceivedAt: cr.receivedAt, DeadlineAt: cr.deadlineAt}
}

func (b *Bridge) forwardInteraction(id any, method string, params map[string]any, kind string) {
	now := time.Now()
	b.clientReqMu.Lock()
	defer b.clientReqMu.Unlock()
	b.mu.Lock()
	stdin := b.stdin
	sid := sessionIdExplicit(params)
	if sid == "" && len(b.sessions) == 1 {
		sid = b.activeSessionID
	}
	b.mu.Unlock()
	key := fmt.Sprintf("%q:%T:%v", sid, id, id)
	if b.seenClientRequests == nil {
		b.seenClientRequests = map[string]struct{}{}
	}
	if _, seen := b.seenClientRequests[key]; seen {
		return
	}
	b.seenClientRequests[key] = struct{}{}
	if kind == "" || sid == "" || paramsIsReplay(params) {
		go writeAgentMessage(stdin, map[string]any{kJSONRPC: "2.0", kID: id, kError: map[string]any{"code": -32601, "message": "无法识别交互或所属会话"}})
		return
	}
	reqID := fmt.Sprintf("acp_cr_%d", b.nextClientReqID.Add(1))
	cr := &clientRequest{stdin: stdin, AgentID: id, SessionID: sid, Method: method, Params: params, receivedAt: now.UnixMilli(), kind: kind, isPermission: kind == "permission"}
	if budget, ok := b.clientRequestBudget(cr); ok {
		cr.deadlineAt = now.Add(budget).UnixMilli()
		cr.timer = time.AfterFunc(time.Until(time.UnixMilli(cr.deadlineAt)), func() { b.expireClientRequest(reqID, cr) })
	}
	b.clientReqs.Store(reqID, cr)
	b.setSessionAwaiting(cr, true)
	b.Broadcast(cr.pending(reqID).Event())
}

// clientRequestBudget is how long the host holds a forwarded request open
// waiting for the browser, and whether it has a host-side deadline at all.
// A permission prompt uses approvalTimeout (the host's own constant). An
// x.ai/ask_user_question uses the budget the user configured for it —
// [toolset.ask_user_question] timeout_secs, the same value the agent
// enforces and the question card counts down from — because expiring it
// early closes a card the user is still looking at (with the FE default of
// 1800s the host's 900s would cut every long question in half).
// timeout_enabled=false means no host-side deadline: the agent still owns
// its own budget, so the host waits rather than inventing one.
func (b *Bridge) clientRequestBudget(cr *clientRequest) (time.Duration, bool) {
	if cr == nil || cr.Method != methodAskUserQuestion {
		return approvalTimeout, true
	}
	return b.askUserQuestionBudget()
}

// askUserQuestionBudget reads [toolset.ask_user_question] from config.toml.
// The file is re-read per question (questions are rare and the settings
// pane writes it live); anything unusable — unreadable file, missing key,
// non-positive value — falls back to the agent's own default.
func (b *Bridge) askUserQuestionBudget() (time.Duration, bool) {
	var ask map[string]any
	if path, err := b.ConfigTOMLPath(); err == nil {
		table, _ := readConfigTable(path)
		ask, _ = readConfigSection(table, "toolset", "ask_user_question")
	}
	switch strings.ToLower(b.agentEnvValue("GROK_ASK_USER_QUESTION_TIMEOUT_ENABLED")) {
	case "0", "false", "no", "off", "disabled":
		return 0, false
	case "1", "true", "yes", "on", "enabled":
	default:
		if ask["timeout_enabled"] == false {
			return 0, false
		}
	}
	secs, err := strconv.ParseInt(b.agentEnvValue("GROK_ASK_USER_QUESTION_TIMEOUT_SECS"), 10, 64)
	if err != nil || secs <= 0 {
		secs, _ = ask["timeout_secs"].(int64)
	}
	if secs > math.MaxInt64/int64(time.Second) {
		return 0, false
	}
	if secs <= 0 {
		return askUserQuestionTimeoutDefault, true
	}
	return time.Duration(secs) * time.Second, true
}

// clientReqMu excludes idle-stop commitment until the pending card is
// replaced by this reservation. Never hold clientReqMu during a pipe write.
func (b *Bridge) pinClientReply() {
	b.mu.Lock()
	b.processUsers++
	b.mu.Unlock()
}

func (b *Bridge) expireClientRequest(reqID string, cr *clientRequest) {
	b.clientReqMu.Lock()
	if v, ok := b.clientReqs.Load(reqID); !ok || v != cr {
		b.clientReqMu.Unlock()
		return
	}
	cr.timedOut = true
	if cr.Method == methodAskUserQuestion {
		cr.result = map[string]any{"outcome": "cancelled"}
	} else {
		cr.errMsg = "审批超时"
	}
	cr.cancel = cr.isPermission
	b.pinClientReply()
	defer b.unpinProcess()
	msg := b.resolveClientRequestLocked(reqID, cr)
	b.clientReqMu.Unlock()
	if msg != nil {
		_ = writeAgentMessage(cr.stdin, msg)
	}
}

func interactionToolID(params map[string]any) string {
	camel, _ := params["toolCallId"].(string)
	snake, _ := params["tool_call_id"].(string)
	return cmp.Or(camel, snake)
}

func (cr *clientRequest) toolID() string {
	if id := interactionToolID(cr.Params); id != "" {
		return id
	}
	tool, _ := cr.Params["toolCall"].(map[string]any)
	if tool == nil {
		tool, _ = cr.Params["tool_call"].(map[string]any)
	}
	id, _ := tool["id"].(string)
	return cmp.Or(interactionToolID(tool), id)
}

func (b *Bridge) retireInteraction(sid, toolID string) {
	if sid == "" || toolID == "" {
		return
	}
	b.clientReqMu.Lock()
	defer b.clientReqMu.Unlock()
	b.clientReqs.Range(func(key, value any) bool {
		request := value.(*clientRequest)
		if request.SessionID == sid && request.toolID() == toolID {
			request.retired, request.cancel = true, true
			b.resolveClientRequestLocked(key.(string), request)
		}
		return true
	})
}

// broadcastClientRequestResolved notifies every SSE subscriber that a
// forwarded client request (permission / x.ai question / …) is no longer
// pending. Clients remove matching pending / xaiRequests rows by requestId.
// method / cancelled / error / outcome ride along so a sibling tab can
// apply side effects (e.g. leave plan mode after exit_plan_mode) without
// waiting on a later CurrentModeUpdate that the shell may drop.
func (b *Bridge) broadcastClientRequestResolved(reqID string, cr *clientRequest) {
	ev := Event{
		kType:       "client_request_resolved",
		"requestId": reqID,
	}
	if cr == nil {
		b.Broadcast(ev)
		return
	}
	ev["receivedAt"], ev["interactionKind"] = cr.receivedAt, cr.kind
	if cr.timedOut {
		ev["timedOut"] = true
	}
	if cr.SessionID != "" {
		ev[kSessionID] = cr.SessionID
	}
	if cr.Method != "" {
		ev[kMethod] = cr.Method
	}
	if cr.cancel {
		ev["cancelled"] = true
	}
	if cr.errMsg != "" {
		ev["error"] = cr.errMsg
	}
	if cr.result != nil {
		ev["result"] = cr.result
		if o, ok := cr.result["outcome"].(string); ok && o != "" {
			ev["outcome"] = o
		}
	}
	b.Broadcast(ev)
}

// Bookkeeping finishes before I/O: a blocked old pipe must not block restart.
func (b *Bridge) resolveClientRequestLocked(reqID string, cr *clientRequest) map[string]any {
	if !b.clientReqs.CompareAndDelete(reqID, cr) {
		return nil
	}
	if cr.timer != nil {
		cr.timer.Stop()
	}
	defer b.broadcastClientRequestResolved(reqID, cr)
	// Another request in the same session may still be awaiting input.
	awaiting := false
	b.clientReqs.Range(func(_, value any) bool {
		if value.(*clientRequest).SessionID == cr.SessionID {
			awaiting = true
		}
		return !awaiting
	})
	b.setSessionAwaiting(cr, awaiting)
	if cr.retired {
		return nil
	}
	msg := map[string]any{kJSONRPC: "2.0", kID: cr.AgentID}
	switch {
	case cr.cancel && cr.isPermission:
		msg[kResult] = permissionResult(map[string]any{"outcome": "cancelled"}, cr.meta)
	case cr.cancel:
		msg[kError] = map[string]any{"code": -32800, "message": "已取消"}
	case cr.errMsg != "":
		code := -32001
		if cr.timedOut {
			code = -32002
		}
		msg[kError] = map[string]any{"code": code, "message": cr.errMsg}
	case cr.isPermission:
		msg[kResult] = permissionResult(cr.outcome, cr.meta)
	default:
		msg[kResult] = cr.result
	}
	return msg
}

// permissionResult wraps an ACP permission outcome with the optional
// response `_meta` — the ACP wire shape is result = {outcome, _meta?}
// (RequestPermissionResponse; `_meta` reserved for client/agent extension
// metadata). The meta object carries exactly the keys the TUI puts there:
// BashCommandSelectedTerms {command_parts, is_glob} or {followup_message}.
func permissionResult(outcome map[string]any, meta map[string]any) map[string]any {
	if len(meta) == 0 {
		return map[string]any{"outcome": outcome}
	}
	return map[string]any{
		"outcome": outcome,
		kMeta:     meta,
	}
}

// Claim the exact card under the lifecycle lock, then write to the pipe that
// issued the request. A blocked pipe must not hold up process retirement.
func (b *Bridge) RespondInteraction(body capri.ClientResponse) error {
	if !body.ValidEnvelope() {
		return protocol.ErrInvalid
	}
	b.clientReqMu.Lock()
	raw, ok := b.clientReqs.Load(body.RequestID)
	if !ok {
		b.clientReqMu.Unlock()
		return protocol.ErrNotFound
	}
	cr := raw.(*clientRequest)
	if cr.SessionID != body.SessionID || cr.receivedAt != body.ReceivedAt || cr.deadlineAt != 0 && time.Now().UnixMilli() >= cr.deadlineAt {
		b.clientReqMu.Unlock()
		return protocol.ErrNotFound
	}
	if err := cr.applyResponse(body); err != nil {
		b.clientReqMu.Unlock()
		return err
	}
	b.pinClientReply()
	defer b.unpinProcess()
	msg := b.resolveClientRequestLocked(body.RequestID, cr)
	b.clientReqMu.Unlock()
	return writeAgentMessage(cr.stdin, msg)
}

func (cr *clientRequest) applyResponse(body capri.ClientResponse) error {
	if body.InteractionKind != cr.kind {
		return protocol.ErrInvalid
	}
	if cr.isPermission && body.Error == "" {
		answer, err := response.Permission(body.Result)
		if err != nil {
			return err
		}
		return cr.applyPermission(answer)
	}
	if body.Error == "" && !cr.validResult(body.Result) {
		return protocol.ErrInvalid
	}
	cr.errMsg, cr.result = body.Error, body.Result
	return nil
}

func (cr *clientRequest) applyPermission(body capri.PermissionResult) error {
	var selected, reject string
	var optionMeta map[string]any
	matches, rejects := 0, 0
	options, _ := cr.Params["options"].([]any)
	for _, raw := range options {
		opt, _ := raw.(map[string]any)
		id, _ := opt["optionId"].(string)
		kind, _ := opt["kind"].(string)
		if id == body.OptionID && id != "" {
			selected = kind
			optionMeta, _ = opt["meta"].(map[string]any)
			matches++
		}
		if kind == "reject_once" || kind == "rejectOnce" {
			reject = id
			rejects++
		}
	}
	if body.OptionID != "" && matches != 1 {
		return protocol.ErrInvalid
	}
	followup := strings.TrimSpace(body.FollowupMessage)
	if body.Outcome == "cancelled" {
		if body.Scope != nil || body.OptionID != "" && !strings.HasPrefix(selected, "reject") {
			return protocol.ErrInvalid
		}
		if followup != "" {
			if selected == "reject_once" || selected == "rejectOnce" {
				reject = body.OptionID
			} else if rejects != 1 {
				reject = ""
			}
			if reject != "" {
				cr.outcome = map[string]any{"outcome": "selected", "optionId": reject}
				cr.meta = map[string]any{"followup_message": followup}
				return nil
			}
		}
		cr.cancel = true
		return nil
	}
	if matches != 1 || followup != "" {
		return protocol.ErrInvalid
	}
	if scope := body.Scope; scope != nil {
		if strings.HasPrefix(selected, "reject") {
			return protocol.ErrInvalid
		}
		switch scope.Kind {
		case "":
			if body.OptionID != "allow-always-command" || len(scope.CommandParts) == 0 || scope.IsGlob && len(scope.CommandParts) != 1 || scope.Server != "" || scope.ToolName != "" {
				return protocol.ErrInvalid
			}
			for _, part := range scope.CommandParts {
				if strings.TrimSpace(part) == "" {
					return protocol.ErrInvalid
				}
			}
			cr.meta = map[string]any{"command_parts": scope.CommandParts, "is_glob": scope.IsGlob}
		case "tool", "server":
			if len(scope.CommandParts) != 0 || scope.IsGlob || body.OptionID != "allow-always-mcp" {
				return protocol.ErrInvalid
			}
			if scope.Kind == "tool" && scope.ToolName != "" && scope.Server == "" && scope.ToolName == optionMeta["tool_name"] {
				cr.meta = map[string]any{"kind": "tool", "tool_name": scope.ToolName}
			} else if scope.Kind == "server" && scope.Server != "" && scope.ToolName == "" && scope.Server == optionMeta["server_prefix"] {
				cr.meta = map[string]any{"kind": "server", "server": scope.Server}
			} else {
				return protocol.ErrInvalid
			}
		default:
			return protocol.ErrInvalid
		}
	}
	cr.outcome = map[string]any{"outcome": "selected", "optionId": body.OptionID}
	return nil
}
