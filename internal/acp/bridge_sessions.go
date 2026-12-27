package acp

import (
	"context"
	"errors"
	"log"
	"time"
)

// NewSession creates a brand-new session in the (already booted) agent
// process and makes it the active session. Other sessions keep running —
// this is what powers the parallel dashboard.
func (b *Bridge) NewSession(ctx context.Context, sc SessionConfig) error {
	_, err := b.CreateSession(ctx, sc)
	return err
}

func (b *Bridge) CreateSession(ctx context.Context, sc SessionConfig) (string, error) {
	if err := b.acquireProcess(ctx); err != nil {
		return "", err
	}
	defer b.unpinProcess()
	return b.createSession(ctx, sc)
}

// Grok applies permission notifications only to resident actors. Restore the
// mode on the actual attach, unless the caller supplied a newer choice.
func (b *Bridge) attachMeta(id string, seed map[string]any) (map[string]any, uint64) {
	meta := withUserMessageEcho(seed)
	b.mu.Lock()
	defer b.mu.Unlock()
	var mode string
	if s := b.sessions[id]; s != nil {
		mode = s.restorePermission
	} else if len(b.sessions) == 0 && b.permMode != "ask" {
		// A client may have set permissions before creating the first actor.
		mode = b.permMode
	}
	if mode != "" && pick([]map[string]any{seed}, "yoloMode", "autoMode", "auto_mode", "yolo_mode", "permissionMode", "permission_mode") == nil {
		meta["yoloMode"] = mode == "always-approve"
		meta["autoMode"] = mode == "auto"
	}
	return meta, b.permRevision
}

// Grok applies positive permission seeds on both cold and warm attach. A
// focus-only request never reaches the actor. Called under b.mu after success.
func (b *Bridge) applyPermissionSeedLocked(s *SessionState, meta map[string]any, revision uint64) {
	s.restorePermission = ""
	switch {
	case revision != b.permRevision:
		s.permissionMode = b.permMode
	case meta["yoloMode"] == true:
		s.permissionMode = "always-approve"
	case meta["autoMode"] == true || meta["auto_mode"] == true:
		s.permissionMode = "auto"
	case meta["yoloMode"] == false && meta["autoMode"] == false:
		s.permissionMode = "ask"
	case s.unloaded:
		s.permissionMode = ""
	}
}

// createSession calls session/new and registers the session in the roster.
func (b *Bridge) createSession(ctx context.Context, sc SessionConfig) (string, error) {
	cwd := sc.Cwd
	if cwd == "" {
		cwd = mustCwd()
	}
	cwd = normCwd(cwd)
	addDirs := sc.AdditionalDirectories
	if addDirs == nil {
		addDirs = []string{}
	}
	mcp := sc.MCPServers
	if mcp == nil {
		mcp = []map[string]any{}
	}
	params := map[string]any{
		"cwd":                   cwd,
		"additionalDirectories": addDirs,
		"mcpServers":            mcp,
	}
	// Client-supplied session seeds (permission mode flags etc.) ride the
	// params `_meta`, exactly like the TUI's SessionFlags.to_meta().
	// 回显开关（clientUserMessageEcho）无条件带上，与 seeds 合并。
	seed, permissionRevision := b.attachMeta("", sc.Meta)
	params[kMeta] = seed
	sessRes, err := b.request(ctx, "session/new", params, bootTimeout)
	if err != nil {
		// 假设 agent 可靠：创建失败直接报错，不杀进程、不自愈。
		b.setBootError(err.Error())
		b.Broadcast(Event{kType: kError, "message": err.Error()})
		return "", err
	}

	sid, _ := sessRes[kSessionID].(string)
	if sid == "" {
		// 协议级异常：agent 应答了但没给 sessionId —— 报错返回，不杀
		// 进程；是否需要重启由用户决定。
		err := errors.New("session/new 未返回 sessionId")
		b.setBootError(err.Error())
		b.Broadcast(Event{kType: kError, "message": err.Error()})
		return "", err
	}

	now := time.Now().UnixMilli()
	b.mu.Lock()
	s := b.sessions[sid]
	if s == nil {
		s = &SessionState{SessionID: sid, CreatedAt: now}
		b.sessions[sid] = s
	}
	s.Cwd = cwd
	b.applyPermissionSeedLocked(s, seed, permissionRevision)
	s.unloaded = false
	s.modes = sessRes["modes"]
	s.configOpts = sessRes[kConfigOptions]
	s.models = sessRes["models"]
	// session/new 响应 `_meta`（agent 下发）原样存下，所有者 Status
	// 透传；缺省为 nil（absent key ≠ off）。
	s.sessionMeta = sessRes[kMeta]
	b.activeSessionID = sid
	b.rememberSessionLocked(sid, cwd)
	b.ready = true
	b.bootError = ""
	ready := b.readySnapshotLocked(s)
	b.mu.Unlock()

	b.Broadcast(ready.Event())
	b.broadcastRosterChange()
	return sid, nil
}

func (b *Bridge) authenticate(ctx context.Context, init map[string]any) error {
	methodsRaw, _ := init["authMethods"].([]any)
	var methodIDs []string
	for _, m := range methodsRaw {
		mm, _ := m.(map[string]any)
		if id, _ := mm[kID].(string); id != "" {
			methodIDs = append(methodIDs, id)
		}
	}
	// 透传 agent 的认证信息：客户端不做能力判断（不检查 XAI_API_KEY
	// 等环境变量），完全采用 agent 广告的方法——agent 只在有可用凭证
	// 时才广告对应方法（env key / BYOK / 登录态），认证端还会按
	// `[auth] preferred_method` 兜底校验，客户端自行推导 api_key vs
	// session 曾导致 OIDC refresh 回归。
	// 优先采用 agent 声明的 defaultAuthMethodId（agent 是权威），
	// 未声明时取广告列表的第一个方法。
	// 注意：initialize 响应的认证字段在 `_meta`（带下划线，与请求侧
	// 一致）；读 `meta` 会永远落空而回退到第一个方法（xai.api_key），
	// 导致 session 认证（OIDC/cached_token）失效、模型请求 401。
	var methodID string
	if meta, ok := init[kMeta].(map[string]any); ok {
		if id, _ := meta["defaultAuthMethodId"].(string); id != "" {
			for _, m := range methodIDs {
				if m == id {
					methodID = id
					break
				}
			}
		}
	}
	if methodID == "" && len(methodIDs) > 0 {
		methodID = methodIDs[0]
	}
	if methodID == "" {
		return errors.New("没有可用的认证方式：agent 未广告任何认证方法（请先运行 `grok login`，或设置 XAI_API_KEY / per-model api_key）")
	}
	// The agent's AuthRequestMeta (mvp_agent/mod.rs:1203) reads
	// headless/reauth/use_oauth/force_interactive/request_seq from the
	// authenticate `_meta`. headless stays true; the rest are env-driven
	// and omitted when absent (absent key = current behavior exactly).
	meta := map[string]any{"headless": true}
	if boolEnv("ACP_AUTH_REAUTH") {
		meta["reauth"] = true
	}
	if boolEnv("ACP_AUTH_USE_OAUTH") {
		meta["use_oauth"] = true
	}
	if boolEnv("ACP_AUTH_FORCE_INTERACTIVE") {
		meta["force_interactive"] = true
	}
	if v, ok := intEnv("ACP_AUTH_REQUEST_SEQ"); ok {
		meta["request_seq"] = v
	}
	res, err := b.request(ctx, "authenticate", map[string]any{
		"methodId": methodID,
		kMeta:      meta,
	}, bootTimeout)
	if err != nil {
		return err
	}
	// AuthMeta: 响应 `_meta`（email/auth_mode/team_id/team_name/is_zdr/
	// team_role/coding_data_retention_opt_out/show_resolved_model/gate/
	// subscription_tier）原样存下，所有者 Status 透传；缺省为 nil
	// （absent key ≠ off）。显式归 nil：类型断言的失败值是有类型的 nil
	// map，直接存入 any 字段会让 omitempty 失效。
	b.mu.Lock()
	b.authMeta = nil
	if m, ok := res[kMeta].(map[string]any); ok {
		b.authMeta = m
	}
	b.mu.Unlock()
	return nil
}

// HasSession reports whether the named session is in the roster — a pure
// in-memory check with no agent interaction. handlePrompt uses it to 404
// an explicitly-targeted unknown session synchronously, before accepting
// the prompt.
func (b *Bridge) HasSession(sessionID string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	_, ok := b.sessions[sessionID]
	return ok
}

func (b *Bridge) SessionUnloaded(id string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	s := b.sessions[id]
	return s != nil && s.unloaded
}

// SessionDone identifies one attachment even when the next process resumes
// the same ID. Idle unload preserves the attachment and its roster entry.
func (b *Bridge) SessionDone(id string) <-chan struct{} {
	b.mu.Lock()
	defer b.mu.Unlock()
	s := b.sessions[id]
	if s == nil {
		return nil
	}
	if s.done == nil {
		s.done = make(chan struct{})
	}
	return s.done
}

// LoadSession switches the active session to a historical one (session/load),
// so subsequent prompts and live updates belong to that session.
//
// The load response carries the restored session's SessionModelState (the
// model that was active when the session was saved, after availability
// fallbacks). We surface it on the ready event so the UI caption matches
// the restored session instead of the process-global boot model.
//
// If the target session is already live in this host and has a turn in
// flight (Busy), we only re-focus the UI onto it — calling agent
// session/load would conflict with the running turn (previously 409).
//
// An optional meta map (client-supplied permission-mode seeds, e.g.
// yoloMode/autoMode) is forwarded as the session/load params `_meta` —
// the TUI's SessionFlags.to_meta() analog. Omitted = current behavior
// exactly (no `_meta` key on the wire).
func (b *Bridge) LoadSession(ctx context.Context, sessionID, cwd string, meta ...map[string]any) (map[string]any, error) {
	return b.loadSession(ctx, sessionID, cwd, false, meta...)
}

// Concurrent operations on an evicted actor share one cold attach. The
// native prompt queue can accept overlapping prompts once that attach ends.
func (b *Bridge) ensureResident(ctx context.Context, id string) error {
	_, err := b.loadSession(ctx, id, "", true)
	return err
}

func (b *Bridge) reserveLoadLocked(id string) (func(), error) {
	s := b.sessions[id]
	if s == nil {
		if _, reserved := b.nativeTargets.LoadOrStore(id, true); reserved {
			return nil, &HTTPError{Code: 409, Msg: "会话历史操作中"}
		}
		return func() { b.nativeTargets.Delete(id) }, nil
	}
	if _, reserved := b.nativeTargets.Load(id); reserved || s.historyWrite {
		return nil, &HTTPError{Code: 409, Msg: "会话历史操作中"}
	}
	s.loading++
	return func() { b.mu.Lock(); s.loading--; b.mu.Unlock() }, nil
}

func (b *Bridge) loadSession(ctx context.Context, sessionID, cwd string, implicit bool, meta ...map[string]any) (map[string]any, error) {
	if sessionID == "" {
		return nil, &HTTPError{Code: 400, Msg: "需要 sessionId"}
	}
	if err := b.pinProcess(ctx); err != nil {
		return nil, err
	}
	defer b.unpinProcess()
	b.mu.Lock()
	for {
		s := b.sessions[sessionID]
		if s == nil || !s.unloaded {
			if implicit {
				b.mu.Unlock()
				return nil, nil
			}
			break
		}
		if s.restoring == nil {
			s.restoring = make(chan struct{})
			defer func() {
				b.mu.Lock()
				close(s.restoring)
				s.restoring = nil
				b.mu.Unlock()
			}()
			if implicit {
				cwd = s.Cwd
			}
			break
		}
		done := s.restoring
		b.mu.Unlock()
		select {
		case <-done:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		b.mu.Lock()
	}
	releaseLoad, err := b.reserveLoadLocked(sessionID)
	if err != nil {
		b.mu.Unlock()
		return nil, err
	}
	defer releaseLoad()
	if s := b.sessions[sessionID]; s != nil && cwd != "" && cwd != s.Cwd {
		delete(b.commandUpdates, sessionID)
	}
	if s := b.sessions[sessionID]; s != nil && s.Busy {
		// Focus-only path for an in-flight session.
		if cwd != "" {
			s.Cwd = cwd
		}
		b.activeSessionID = sessionID
		b.rememberSessionLocked(sessionID, s.Cwd)
		b.ready = true
		b.bootError = ""
		sessRes := map[string]any{"busy": true, "compacting": s.compact != nil}
		if s.models != nil {
			sessRes["models"] = s.models
		}
		if s.configOpts != nil {
			sessRes[kConfigOptions] = s.configOpts
		}
		ready := b.readySnapshotLocked(s)
		if ready.Modes != nil {
			sessRes["modes"] = ready.Modes
		}
		b.mu.Unlock()

		b.Broadcast(ready.Event())
		// A manual compaction has no matching prompt done event.
		if sessRes["compacting"] != true {
			b.Broadcast(Event{kType: "busy", kSessionID: sessionID})
		}
		b.broadcastRosterChange()
		return sessRes, nil
	}
	b.mu.Unlock()

	// Capture the session's last-known reasoning effort BEFORE the agent
	// call. Agent session/load remaps persisted model ids to current
	// catalog keys (e.g. deepseek-v4-flash → deepseek-v4-flash-go) and
	// answers WITHOUT a reasoningEffort — the FE would then fall back to
	// the mapped model's default effort (e.g. low), silently discarding
	// the user's choice (e.g. max). The remap broadcast can also race in
	// while the request is in flight, so read the cache up-front rather
	// than after the response.
	prevEffort := ""
	b.mu.Lock()
	if s := b.sessions[sessionID]; s != nil {
		if m, ok := s.models.(map[string]any); ok {
			if e, ok := m["reasoningEffort"].(string); ok {
				prevEffort = e
			}
		}
	}
	b.mu.Unlock()

	if err := b.ensureBooted(ctx); err != nil {
		return nil, err
	}
	params := map[string]any{
		kSessionID:   sessionID,
		"cwd":        cwd,
		"mcpServers": []any{},
	}
	var seed map[string]any
	if len(meta) > 0 {
		seed = meta[0]
	}
	// 回显开关始终带上，包括没有权限种子的请求。
	seed, permissionRevision := b.attachMeta(sessionID, seed)
	params[kMeta] = seed
	// Multi-tab: agent session/load REPLAYS the full conversation as
	// session/update over the shared SSE bus. The tab that called
	// /api/session-load drops those via historyLoading + HTTP history;
	// every OTHER tab that is viewing the same session would otherwise
	// APPEND the replay onto its existing scrollback (doubled timeline).
	// Announce before the agent call so peers arm the drop gate first.
	if !implicit {
		b.Broadcast(Event{
			kType:      "session_load_started",
			kSessionID: sessionID,
			"cwd":      cwd,
		})
	}
	loadCtx := ctx
	if implicit {
		loadCtx = context.WithoutCancel(ctx)
	}
	sessRes, err := b.request(loadCtx, "session/load", params, bootTimeout)
	if err != nil {
		if !implicit {
			// Peers that armed on started must unstick (reload or clear gate).
			b.Broadcast(Event{
				kType:      "session_load_finished",
				kSessionID: sessionID,
				"cwd":      cwd,
				"ok":       false,
			})
		}
		return nil, err
	}

	b.mu.Lock()
	act := b.sessions[sessionID]
	if act == nil {
		act = &SessionState{SessionID: sessionID, CreatedAt: time.Now().UnixMilli()}
		b.sessions[sessionID] = act
	}
	act.Cwd = cwd
	b.applyPermissionSeedLocked(act, seed, permissionRevision)
	act.unloaded = false
	b.ready = true
	b.bootError = ""
	// Prefer fields from the load response — they reflect the restored session.
	if m, ok := sessRes["models"]; ok && m != nil {
		act.models = m
		// 保留用户原选的 reasoningEffort：agent 在 load 时把持久化的
		// 模型 id 映射到当前 catalog 键（如 deepseek-v4-flash →
		// deepseek-v4-flash-go），响应 models 缺省 effort 时用缓存值
		// 补上，避免前端回落到新模型的默认档（如 low）静默覆盖用户
		// 原选的 max。ready 快照会复制补齐后的选择。
		if prevEffort != "" {
			if mm, ok := m.(map[string]any); ok {
				if cur, _ := mm["reasoningEffort"].(string); cur == "" {
					mm["reasoningEffort"] = prevEffort
				}
			}
		}
	}
	if modes, ok := sessRes["modes"]; ok && modes != nil {
		act.modes = modes
	}
	if co, ok := sessRes[kConfigOptions]; ok && co != nil {
		act.configOpts = co
	}
	// session/load 响应 `_meta` 原样存下（缺省保留 roster 旧值，与
	// models/modes 的处理一致），所有者 Status 透传。
	if m, ok := sessRes[kMeta]; ok && m != nil {
		act.sessionMeta = m
	}
	b.activeSessionID = sessionID
	b.rememberSessionLocked(sessionID, cwd)
	ready := b.readySnapshotLocked(act)
	b.mu.Unlock()

	if sessRes == nil {
		sessRes = map[string]any{}
	}
	// Cold load is never mid-turn.
	sessRes["busy"] = false
	if ready.Modes != nil {
		sessRes["modes"] = ready.Modes
	}

	b.Broadcast(ready.Event())
	// Replay stream is complete once session/load returns — peers can
	// rebuild from HTTP history now (initiator already does via its own
	// loadHistory; this flag is for multi-tab viewers of the same sid).
	if n := b.replayDropped.Swap(0); n > 0 {
		log.Printf("[Capri-host] session/load %s：拦下 %d 条重放事件（历史走 HTTP，不上总线）", sessionID[:min(8, len(sessionID))], n)
	}
	if !implicit {
		b.Broadcast(Event{
			kType:      "session_load_finished",
			kSessionID: sessionID,
			"cwd":      ready.Cwd,
			"ok":       true,
		})
	}
	b.broadcastRosterChange()
	if implicit && ctx.Err() != nil {
		return sessRes, ctx.Err()
	}
	return sessRes, nil
}

// ResumeSession switches the active session to a paused one (session/resume),
// mirroring LoadSession: the resume response's models/modes/configOptions
// win over the roster cache, the ready event is broadcast in the same shape,
// and a busy in-flight target takes the same focus-only path (re-focus +
// re-announce busy, no agent call — session/resume would conflict with the
// running turn).
//
// An optional meta map (client-supplied seeds, e.g. permission-mode flags)
// is forwarded as the session/resume params `_meta` — the LoadSession
// analog. Omitted = current behavior exactly (no `_meta` key on the wire;
// additionalDirectories stays []).
func (b *Bridge) ResumeSession(ctx context.Context, sessionID, cwd string, meta ...map[string]any) (map[string]any, error) {
	if sessionID == "" {
		return nil, &HTTPError{Code: 400, Msg: "需要 sessionId"}
	}
	if err := b.pinProcess(ctx); err != nil {
		return nil, err
	}
	defer b.unpinProcess()
	if result, err := b.resumeLocal(sessionID, cwd, meta); err != nil || result != nil {
		return result, err
	}
	b.mu.Lock()
	releaseLoad, err := b.reserveLoadLocked(sessionID)
	if err != nil {
		b.mu.Unlock()
		return nil, err
	}
	defer releaseLoad()
	if s := b.sessions[sessionID]; s != nil && cwd != "" && cwd != s.Cwd {
		delete(b.commandUpdates, sessionID)
	}
	if s := b.sessions[sessionID]; s != nil && s.Busy {
		// Focus-only path for an in-flight session (mirror LoadSession).
		if cwd != "" {
			s.Cwd = cwd
		}
		b.activeSessionID = sessionID
		b.rememberSessionLocked(sessionID, s.Cwd)
		b.ready = true
		b.bootError = ""
		sessRes := map[string]any{"busy": true, "compacting": s.compact != nil}
		if s.models != nil {
			sessRes["models"] = s.models
		}
		if s.configOpts != nil {
			sessRes[kConfigOptions] = s.configOpts
		}
		ready := b.readySnapshotLocked(s)
		if ready.Modes != nil {
			sessRes["modes"] = ready.Modes
		}
		b.mu.Unlock()

		b.Broadcast(ready.Event())
		// A manual compaction has no matching prompt done event.
		if sessRes["compacting"] != true {
			b.Broadcast(Event{kType: "busy", kSessionID: sessionID})
		}
		b.broadcastRosterChange()
		return sessRes, nil
	}
	b.mu.Unlock()

	// Same effort-preservation rule as LoadSession: capture the cache
	// up-front (the remap broadcast can race in during the request), then
	// fill a missing reasoningEffort in the resume response models with
	// the session's last-known value.
	prevEffort := ""
	b.mu.Lock()
	if s := b.sessions[sessionID]; s != nil {
		if m, ok := s.models.(map[string]any); ok {
			if e, ok := m["reasoningEffort"].(string); ok {
				prevEffort = e
			}
		}
	}
	b.mu.Unlock()

	if err := b.ensureBooted(ctx); err != nil {
		return nil, err
	}
	params := map[string]any{
		kSessionID:              sessionID,
		"cwd":                   cwd,
		"mcpServers":            []any{},
		"additionalDirectories": []any{},
	}
	var seed map[string]any
	if len(meta) > 0 {
		seed = meta[0]
	}
	seed, permissionRevision := b.attachMeta(sessionID, seed)
	params[kMeta] = seed
	sessRes, err := b.request(ctx, "session/resume", params, bootTimeout)
	if err != nil {
		return nil, err
	}

	b.mu.Lock()
	act := b.sessions[sessionID]
	if act == nil {
		act = &SessionState{SessionID: sessionID, CreatedAt: time.Now().UnixMilli()}
		b.sessions[sessionID] = act
	}
	act.Cwd = cwd
	b.applyPermissionSeedLocked(act, seed, permissionRevision)
	act.unloaded = false
	b.ready = true
	b.bootError = ""
	// Prefer fields from the resume response — they reflect the session.
	if m, ok := sessRes["models"]; ok && m != nil {
		act.models = m
		// 同 LoadSession：响应 models 缺 reasoningEffort 时用会话已知
		// 档位补上（agent 模型 id 映射场景），避免静默重置为用户未
		// 选过的默认档。
		if prevEffort != "" {
			if mm, ok := m.(map[string]any); ok {
				if cur, _ := mm["reasoningEffort"].(string); cur == "" {
					mm["reasoningEffort"] = prevEffort
				}
			}
		}
	}
	if modes, ok := sessRes["modes"]; ok && modes != nil {
		act.modes = modes
	}
	if co, ok := sessRes[kConfigOptions]; ok && co != nil {
		act.configOpts = co
	}
	// session/resume 响应 `_meta` 原样存下（缺省保留 roster 旧值），
	// 所有者 Status 透传。
	if m, ok := sessRes[kMeta]; ok && m != nil {
		act.sessionMeta = m
	}
	b.activeSessionID = sessionID
	b.rememberSessionLocked(sessionID, cwd)
	ready := b.readySnapshotLocked(act)
	b.mu.Unlock()

	if sessRes == nil {
		sessRes = map[string]any{}
	}
	// A resumed session is never mid-turn.
	sessRes["busy"] = false
	if ready.Modes != nil {
		sessRes["modes"] = ready.Modes
	}

	b.Broadcast(ready.Event())
	b.broadcastRosterChange()
	return sessRes, nil
}

// CloseSession forgets an attachment. An evicted actor is already closed.
func (b *Bridge) CloseSession(ctx context.Context, sessionID string) (map[string]any, error) {
	if err := b.pinProcess(ctx); err != nil {
		return nil, err
	}
	defer b.unpinProcess()
	release, err := b.reserveClose(sessionID)
	if err != nil {
		return nil, err
	}
	defer release()
	b.mu.Lock()
	if s := b.sessions[sessionID]; s != nil && s.unloaded && s.loading == 0 {
		b.forgetSessionLocked(sessionID)
		b.mu.Unlock()
		b.broadcastRosterChange()
		return map[string]any{}, nil
	}
	b.mu.Unlock()
	if err := b.ensureBooted(ctx); err != nil {
		return nil, err
	}
	sessRes, err := b.request(ctx, "session/close", map[string]any{
		kSessionID: sessionID,
	}, 30*time.Second)
	if err != nil {
		return nil, err
	}
	b.releaseExitedTerminals(ctx, sessionID)

	b.mu.Lock()
	// 与 SessionDelete 同一套 per-session 清理：名册、队列快照、用量
	// 去重缓存、生成速率分桶与 last-session 指针。
	b.forgetSessionLocked(sessionID)
	b.mu.Unlock()
	b.broadcastRosterChange()
	return sessRes, nil
}

// forgetSessionLocked drops every per-session index entry for sid: the
// roster row, the observed-turn entry, queue snapshot, usage dedup cache,
// live tool resolver and gen-rate bucket, plus the active-session /
// last-session pointers when they pointed at it. The caller holds b.mu.
func (b *Bridge) forgetSessionLocked(sessionID string) {
	delete(b.commandUpdates, sessionID)
	if s := b.sessions[sessionID]; s != nil && s.done != nil {
		close(s.done)
	}
	delete(b.sessions, sessionID)
	if b.turns != nil {
		delete(b.turns, sessionID)
	}
	if b.queueSnapshots != nil {
		delete(b.queueSnapshots, sessionID)
		delete(b.queueEdits, sessionID)
	}
	if b.usageLastUsed != nil {
		delete(b.usageLastUsed, sessionID)
	}
	if b.liveTools != nil {
		delete(b.liveTools, sessionID)
	}
	b.genRate.discard(sessionID)
	if b.activeSessionID == sessionID {
		b.activeSessionID = ""
	}
	if b.lastSessionID == sessionID {
		b.lastSessionID = ""
		b.lastSessionCwd = ""
	}
}

// The timeline endpoint can replay Grok's own history. Reserve the roster
// entry now and let the ordinary unloaded-session path attach on first use.
func (b *Bridge) resumeLocal(id, cwd string, meta []map[string]any) (map[string]any, error) {
	cwd = normCwd(cwd)
	b.mu.Lock()
	s := b.sessions[id]
	cold := s == nil || s.unloaded
	b.mu.Unlock()
	if !cold || cwd == "" {
		return nil, nil
	}
	file, err := b.openHistoryUpdates(id, cwd)
	if errors.Is(err, errLocalHistoryUnavailable) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	file.Close()
	b.mu.Lock()
	if _, reserved := b.nativeTargets.Load(id); reserved {
		b.mu.Unlock()
		return nil, &HTTPError{Code: 409, Msg: "会话历史操作中"}
	}
	s = b.sessions[id]
	if s == nil {
		s = &SessionState{SessionID: id, Cwd: cwd, CreatedAt: time.Now().UnixMilli(), unloaded: true, restorePermission: b.permMode}
		b.sessions[id] = s
	}
	if !s.unloaded || normCwd(s.Cwd) != cwd || s.historyWrite || s.loading != 0 || s.closing || s.restoring != nil {
		b.mu.Unlock()
		return nil, nil
	}
	if len(meta) > 0 {
		switch {
		case meta[0]["yoloMode"] == true:
			s.restorePermission = "always-approve"
		case meta[0]["autoMode"] == true:
			s.restorePermission = "auto"
		case meta[0]["yoloMode"] == false && meta[0]["autoMode"] == false:
			s.restorePermission = "ask"
		}
	}
	if s.restorePermission == "" {
		s.restorePermission = "ask"
	}
	b.activeSessionID = id
	b.rememberSessionLocked(id, cwd)
	ready := b.readySnapshotLocked(s)
	b.mu.Unlock()
	b.Broadcast(ready.Event())
	b.broadcastRosterChange()
	return map[string]any{"deferred": true, "models": ready.Models, "modes": ready.Modes, "configOptions": ready.ConfigOptions}, nil
}

// A model write needs the real catalog before validating a staged choice.
func (b *Bridge) RestoreForWrite(ctx context.Context, id string) error {
	return b.ensureResident(ctx, id)
}
