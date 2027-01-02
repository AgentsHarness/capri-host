package server

import (
	"context"
	"net/http"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func requireTarget(w http.ResponseWriter, id string) bool {
	if id == "" {
		writeProtocolError(w, protocol.ErrInvalid)
		return false
	}
	return true
}

func (s *Server) handlePrompt(w http.ResponseWriter, r *http.Request) {
	var body capri.PromptRequest
	if err := readJSONLimit(r, &body, maxRequestBody); err != nil {
		if _, ok := err.(*http.MaxBytesError); ok {
			writeRequestTooLarge(w)
			return
		}
		writeJSON(w, 400, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	if len(body.Blocks) == 0 {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "blocks 不能为空"})
		return
	}
	if !requireTarget(w, body.SessionID) {
		return
	}
	if !s.bridge.HasSession(body.SessionID) {
		writeJSON(w, 404, map[string]any{"ok": false, "error": "会话不存在"})
		return
	}
	if manager, ok := s.bridge.(interface {
		CheckInput(context.Context, string, []capri.ContentBlock) error
	}); ok {
		if err := manager.CheckInput(r.Context(), body.SessionID, body.Blocks); err != nil {
			writeAgentError(w, "prompt", err)
			return
		}
	}
	state := s.bridge.SessionStateOf(body.SessionID)
	if state != nil && state.Compacting {
		writeProtocolError(w, protocol.ErrBusy)
		return
	}
	behavior, _ := body.Meta["streamingBehavior"].(string)
	receipt := promptReceipt{OK: true, SessionID: body.SessionID}
	receipt.PromptID, _ = body.Meta["promptId"].(string)
	if behavior != "" && behavior != capri.FollowUp && behavior != capri.Steer {
		writeProtocolError(w, protocol.ErrInvalid)
		return
	}
	if behavior != "" || state != nil && state.Busy {
		if queue, ok := s.bridge.(protocol.QueueAdmission); ok && s.promptFn == nil {
			if err := queue.AdmitQueuedPrompt(context.WithoutCancel(r.Context()), body); err != nil {
				writeAgentError(w, "prompt", err)
				return
			}
			writeJSON(w, 200, receipt)
			return
		}
		if behavior == "" {
			behavior = capri.FollowUp
		}
		if !s.allowQueue(w, capri.QueueRequest{Target: capri.Target{SessionID: body.SessionID}}, behavior) {
			return
		}
	}
	// 受理即返回：POST 只确认"已受理"（{ok:true}），回合在后台跑，结果
	// （done / error / cancelled + meta）全部经 live 通道（SSE/WS）送达。
	// 请求不再在反代（Cloudflare ~100s / nginx）前挂到回合结束，反代超时
	// （524/504）从根上消失。回合执行路径不变：context.Background() 使
	// 客户端断开不会取消回合——浏览器 crash / 关页后回合照常跑完，进度
	// 与结果仍走 live 通道，只有显式 /api/cancel 能停它。
	// Keep the admission covered until the detached turn reaches the runtime.
	s.work.RLock()
	run := func() error {
		defer s.work.RUnlock()
		if s.promptFn != nil {
			_, err := s.promptFn(context.Background(), body.SessionID, body.Blocks)
			return err
		}
		_, _, err := s.bridge.PromptWithOpts(context.Background(), body.SessionID, body.Blocks,
			body.PromptOpts)
		return err
	}
	if work, ok := r.Context().Value(promptWorkKey{}).(*promptWork); ok {
		work.run = run
	} else {
		go run()
	}
	writeJSON(w, 200, receipt)
}

func (s *Server) handleRecoverStall(w http.ResponseWriter, r *http.Request) {
	var body capri.RecoverStallRequest
	if !readBody(w, r, &body) || !requireTarget(w, body.SessionID) || !requireTarget(w, body.StallID) {
		return
	}
	manager, ok := s.bridge.(interface {
		RecoverStall(context.Context, capri.RecoverStallRequest) error
	})
	if !ok {
		writeProtocolError(w, protocol.ErrUnsupported)
		return
	}
	s.work.RLock()
	defer s.work.RUnlock()
	if err := manager.RecoverStall(context.WithoutCancel(r.Context()), body); err != nil {
		writeAgentError(w, "session/recover-stall", err)
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true})
}

func (s *Server) handleCancel(w http.ResponseWriter, r *http.Request) {
	var body capri.CancelRequest
	if !readBody(w, r, &body) || !requireTarget(w, body.SessionID) {
		return
	}
	meta := map[string]any{}
	if body.CancelTrigger != "" {
		meta["cancelTrigger"] = body.CancelTrigger
	}
	if body.CancelSubagents != nil {
		meta["cancelSubagents"] = *body.CancelSubagents
	}
	if body.RewindIfNoOutput != nil {
		meta["rewindIfNoOutput"] = *body.RewindIfNoOutput
	}
	if body.RewindIfPristine != nil {
		meta["rewindIfPristine"] = *body.RewindIfPristine
	}
	s.bridge.CancelWithMeta(body.SessionID, meta)
	writeJSON(w, 200, map[string]any{"ok": true})
}
