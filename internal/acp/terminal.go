package acp

import (
	"context"
	"encoding/base64"
	"slices"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/agentio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

const terminalOutputLimit = agentio.OutputLimit

type TerminalCommand struct {
	Action     string
	StreamID   string
	Command    string
	Args       []string
	Env        map[string]string
	Name       string
	Shell      string
	Rows, Cols uint16
	Text       string
	Newline    bool
}

type managedTerminal struct {
	id, label              string
	pty, exited, truncated bool
	exitStatus             map[string]any
	output                 agentio.OutputTail
	offset                 int64
}

func (s *SessionState) hasActiveTerminal() bool {
	for _, term := range s.terminals {
		if !term.exited {
			return true
		}
	}
	return s.openingTerminals > 0
}

func (t *managedTerminal) view() map[string]any {
	kind := "grokProcess"
	if t.pty {
		kind = "grokPty"
	}
	result := map[string]any{"streamId": t.id, "kind": kind, "label": t.label, "active": !t.exited}
	if t.exitStatus != nil || t.truncated {
		result["result"] = map[string]any{"exitStatus": t.exitStatus, "truncated": t.truncated}
	}
	return result
}

// PTYs have no native output query. Loading one replays its ring on the
// notification channel. Offsets are exclusive byte positions, including
// bytes already truncated from the start of that ring.
func (b *Bridge) terminalNotification(params map[string]any) {
	id := fieldText(params, "terminalId")
	b.mu.Lock()
	defer b.mu.Unlock()
	for sid, s := range b.sessions {
		term := s.terminals[id]
		if term == nil || !term.pty {
			continue
		}
		if owner := sessionIdExplicit(params); owner != "" && owner != sid {
			return
		}
		switch params["type"] {
		case "exit":
			term.exited = true
			term.exitStatus = map[string]any{"exitCode": params["exitCode"], "signal": params["signal"]}
		case "output":
			end := toInt64(params["outputOffset"])
			data, err := base64.StdEncoding.DecodeString(fieldText(params, "data"))
			start := end - int64(len(data))
			if err != nil || start < 0 || len(data) == 0 {
				return
			}
			oldest := term.offset - int64(term.output.Len())
			if end <= term.offset && start >= oldest {
				return
			}
			if start > term.offset || start < oldest {
				// A replay can fill the gap before the create response arrived.
				if end < term.offset {
					return
				}
				term.truncated = start != 0
				term.output = agentio.OutputTail{}
			} else {
				data = data[term.offset-start:]
			}
			term.offset = end
			if term.output.Len()+len(data) > terminalOutputLimit {
				term.truncated = true
			}
			term.output.Append(data)
		}
		return
	}
}

func (b *Bridge) terminalCall(ctx context.Context, method string, params map[string]any) (map[string]any, error) {
	raw, err := b.request(ctx, "_x.ai/terminal/"+method, params, 60*time.Second)
	if err != nil {
		return nil, err
	}
	if raw["result"] == nil && raw["error"] == nil && method == "pty/resize" {
		return map[string]any{}, nil
	}
	return nativeResult(raw)
}

func (b *Bridge) createTerminal(ctx context.Context, s *SessionState, cwd string, cmd TerminalCommand) (map[string]any, error) {
	env := make([]map[string]string, 0, len(cmd.Env))
	for k, v := range cmd.Env {
		if k == "" || strings.ContainsAny(k, "=\x00") || strings.ContainsRune(v, 0) {
			return nil, protocol.ErrInvalid
		}
		env = append(env, map[string]string{"name": k, "value": v})
	}
	params := map[string]any{kSessionID: s.SessionID, "cwd": cwd, "env": env}
	term := &managedTerminal{pty: cmd.Action == "open", label: cmd.Name}
	method := "create"
	if term.pty {
		method = "pty/create"
		if cmd.Rows == 0 || cmd.Cols == 0 {
			return nil, protocol.ErrInvalid
		}
		params["rows"], params["cols"] = cmd.Rows, cmd.Cols
		if cmd.Shell != "" {
			params["shell"] = cmd.Shell
		}
		if cmd.Name != "" {
			params["name"] = cmd.Name
		} else {
			term.label = "Shell"
		}
	} else {
		if strings.TrimSpace(cmd.Command) == "" {
			return nil, protocol.ErrInvalid
		}
		params["command"], params["outputByteLimit"] = cmd.Command, terminalOutputLimit
		if len(cmd.Args) > 0 {
			params["args"] = cmd.Args
		}
		if term.label == "" {
			term.label = cmd.Command
		}
	}
	b.mu.Lock()
	if len(s.terminals)+s.openingTerminals >= 24 {
		b.mu.Unlock()
		return nil, &HTTPError{Code: 409, Msg: "请先释放已结束的终端"}
	}
	s.openingTerminals++
	b.mu.Unlock()
	// Remember a successful spawn even if the page closes before its reply.
	result, err := b.terminalCall(context.WithoutCancel(ctx), method, params)
	b.mu.Lock()
	s.openingTerminals--
	if err != nil {
		b.mu.Unlock()
		return nil, err
	}
	term.id = fieldText(result, "terminalId")
	if term.id == "" || b.sessions[s.SessionID] != s || s.terminals[term.id] != nil {
		b.mu.Unlock()
		return nil, protocol.ErrConflict
	}
	if s.terminals == nil {
		s.terminals = make(map[string]*managedTerminal)
	}
	s.terminals[term.id] = term
	snapshot := term.view()
	b.mu.Unlock()
	if term.pty {
		// Early notifications may have preceded registration. Reattach once,
		// then use the live offsets instead of replaying on every browser poll.
		_, err = b.terminalCall(context.WithoutCancel(ctx), "pty/load", map[string]any{"terminalId": term.id})
	}
	return snapshot, err
}

// CheckUnloadedSession verifies session ownership without waking or spawning Grok.
func (b *Bridge) CheckUnloadedSession(sid, cwd string) (bool, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	s := b.sessions[sid]
	if s == nil || s.Cwd != cwd || s.closing {
		return false, protocol.ErrNotFound
	}
	return s.unloaded, nil
}

// ListTerminals snapshots managed terminals in memory without waking or spawning Grok.
func (b *Bridge) ListTerminals(sid, cwd string) ([]map[string]any, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	s := b.sessions[sid]
	if s == nil || s.Cwd != cwd || s.closing {
		return nil, protocol.ErrNotFound
	}
	if s.unloaded || len(s.terminals) == 0 {
		return []map[string]any{}, nil
	}
	views := make([]map[string]any, 0, len(s.terminals))
	for _, item := range s.terminals {
		views = append(views, item.view())
	}
	slices.SortFunc(views, func(a, c map[string]any) int {
		return strings.Compare(fieldText(a, "streamId"), fieldText(c, "streamId"))
	})
	return views, nil
}

// RunTerminal is invoked under ReserveSessionAction. No user-provided ID
// can go directly to Grok's global kill, resize, load or input methods.
func (b *Bridge) RunTerminal(ctx context.Context, sid, cwd string, cmd TerminalCommand) (any, error) {
	b.mu.Lock()
	s := b.sessions[sid]
	if s == nil || s.unloaded || s.Cwd != cwd || s.closing {
		b.mu.Unlock()
		return nil, protocol.ErrNotFound
	}
	term := s.terminals[cmd.StreamID]
	if cmd.Action == "list" && cmd.StreamID == "" {
		views := make([]map[string]any, 0, len(s.terminals))
		for _, item := range s.terminals {
			views = append(views, item.view())
		}
		b.mu.Unlock()
		slices.SortFunc(views, func(a, c map[string]any) int {
			return strings.Compare(fieldText(a, "streamId"), fieldText(c, "streamId"))
		})
		return views, nil
	}
	b.mu.Unlock()
	if cmd.Action == "open" || cmd.Action == "run" {
		return b.createTerminal(ctx, s, cwd, cmd)
	}
	if term == nil {
		return nil, protocol.ErrNotFound
	}
	params := map[string]any{kSessionID: sid, "terminalId": term.id}
	switch cmd.Action {
	case "list", "wait":
		if term.pty {
			if cmd.Action == "wait" {
				return nil, protocol.ErrInvalid
			}
			b.mu.Lock()
			view := term.view()
			view["output"] = term.output.String()
			b.mu.Unlock()
			return view, nil
		}
		if cmd.Action == "wait" {
			if _, err := b.terminalCall(ctx, "wait_for_exit", params); err != nil {
				return nil, err
			}
		}
		res, err := b.terminalCall(ctx, "output", params)
		if err != nil {
			return nil, err
		}
		b.mu.Lock()
		if exit, ok := res["exitStatus"].(map[string]any); ok {
			term.exited = true
			term.exitStatus = exit
		}
		term.truncated = res["truncated"] == true
		view := term.view()
		view["output"] = res["output"]
		b.mu.Unlock()
		return view, nil
	case "input", "resize":
		b.mu.Lock()
		active := term.pty && !term.exited && s.terminals[term.id] == term
		b.mu.Unlock()
		if !active {
			return nil, protocol.ErrConflict
		}
		if cmd.Action == "resize" {
			if cmd.Rows == 0 || cmd.Cols == 0 {
				return nil, protocol.ErrInvalid
			}
			params["rows"], params["cols"] = cmd.Rows, cmd.Cols
			return b.terminalCall(ctx, "pty/resize", params)
		}
		if cmd.Newline {
			cmd.Text += "\r"
		}
		if cmd.Text == "" {
			return nil, protocol.ErrInvalid
		}
		params["data"] = base64.StdEncoding.EncodeToString([]byte(cmd.Text))
		return b.XaiNotify(ctx, "x.ai/terminal/pty/input", params)
	case "stop", "release":
		method := "kill"
		if cmd.Action == "release" && !term.pty {
			method = "release"
		}
		result, err := b.terminalCall(ctx, method, params)
		if err != nil {
			return nil, err
		}
		b.mu.Lock()
		term.exited = true
		if term.pty || cmd.Action == "release" {
			delete(s.terminals, term.id)
		}
		b.mu.Unlock()
		return result, nil
	}
	return nil, protocol.ErrInvalid
}

// Grok can retain both exited PTYs and pipe buffers in a process-wide
// registry while other sessions are open. The caller holds reserveClose
// and the process pin across this cleanup.
func (b *Bridge) releaseExitedTerminals(ctx context.Context, sid string) {
	b.mu.Lock()
	methods := make(map[string]string)
	if s := b.sessions[sid]; s != nil {
		for id, term := range s.terminals {
			if !term.exited {
				continue
			}
			methods[id] = "release"
			if term.pty {
				methods[id] = "kill"
			}
		}
	}
	b.mu.Unlock()
	if len(methods) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	for id, method := range methods {
		if ctx.Err() != nil {
			return
		}
		_, _ = b.terminalCall(ctx, method, map[string]any{kSessionID: sid, "terminalId": id})
	}
}

// Check commands whose viewers closed before exit. Only reconcile handles
// present at the start of the query, since creating one can race this list.
func (b *Bridge) refreshTerminals(ctx context.Context) {
	b.mu.Lock()
	active := map[string]*managedTerminal{}
	for _, s := range b.sessions {
		for id, term := range s.terminals {
			if !term.exited {
				active[id] = term
			}
		}
	}
	b.mu.Unlock()
	if len(active) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	res, err := b.terminalCall(ctx, "list", map[string]any{})
	rows, ok := res["terminals"].([]any)
	if err != nil || !ok {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, item := range rows {
		row, _ := item.(map[string]any)
		term := active[fieldText(row, "terminalId")]
		if term == nil || term.exited || row["status"] != "exited" && row["status"] != "error" {
			continue
		}
		term.exited = true
		term.exitStatus = map[string]any{"exitCode": row["exitCode"], "signal": row["signal"]}
	}
}
