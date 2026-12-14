package pi

import (
	"context"
	"strings"
	"sync"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

// Only the explicit composer shell block is executable. Plain text starting
// with !, pasted snippets and prompt attachments stay on the prompt path.
func bashCommand(prompt protocol.Prompt) (string, bool) {
	for _, block := range prompt.Blocks {
		cmd, marked := stdio.Map(block["_meta"])["bash_command"].(string)
		if !marked {
			continue
		}
		if len(prompt.Blocks) != 1 || block["type"] != "text" || block["text"] != cmd || strings.TrimSpace(cmd) == "" {
			return "", true
		}
		return cmd, true
	}
	return "", false
}

type bashStream struct {
	mu             sync.Mutex
	id, turn, tail string
	last           time.Time
}

func (s *bashStream) running() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.id != ""
}

func bashTool(turn, command string, result object) *protocol.Tool {
	tool := &protocol.Tool{ID: "bash-" + turn, Kind: "execute", Title: "bash", Status: "in_progress", Extra: object{"runtimeId": "pi"}}
	if result == nil {
		tool.RawInput = object{"command": command}
		return tool
	}
	tool.Status = "completed"
	if n, ok := result["exitCode"].(float64); ok && n != 0 || result["cancelled"] == true {
		tool.Status = "failed"
	}
	raw := object{}
	for _, key := range []string{"output", "exitCode", "cancelled", "truncated", "fullOutputPath", "fullOutputError"} {
		if value, ok := result[key]; ok {
			raw[key] = value
		}
	}
	if output, ok := raw["output"].(string); ok {
		if clipped, cut := clipToolText(output, toolTextBytes, true); cut {
			raw["output"], raw["truncated"] = clipped, true
		}
	}
	tool.RawOutput = raw
	return tool
}

func bashStop(result object) string {
	if result["cancelled"] == true {
		return "cancelled"
	}
	return "end_turn"
}

func (p *peer) startBash(ctx context.Context, turn, command string) error {
	s := &p.shell
	s.mu.Lock()
	if s.id != "" {
		s.mu.Unlock()
		return protocol.ErrBusy
	}
	frame := object{"type": "bash", "command": command}
	wait, err := p.BeginCall(ctx, frame)
	if err != nil {
		s.mu.Unlock()
		return err
	}
	s.id, s.turn, s.last = stdio.Text(frame["id"]), turn, time.Time{}
	start := time.Now()
	p.sink.Emit(protocol.Event{Type: protocol.ToolCall, TurnID: turn, Tool: bashTool(turn, command, nil)})
	s.mu.Unlock()
	// Pi answers bash only after exit. Release the session operation lock so
	// cancel can send abort_bash, and bind all late events to this turn.
	go func() {
		result, err := wait(context.Background())
		s.mu.Lock()
		s.id, s.turn, s.tail = "", "", ""
		s.mu.Unlock()
		terminal := protocol.Event{Type: protocol.Done, TurnID: turn}
		if err != nil {
			result = object{"output": err.Error()}
			terminal.Type, terminal.Text = protocol.Failed, err.Error()
		} else if bashStop(result) == "cancelled" {
			terminal.Type = protocol.Cancelled
		}
		tool := bashTool(turn, command, result)
		if err != nil {
			tool.Status = "failed"
		}
		tool.RawOutput.(object)["durationMs"] = time.Since(start).Milliseconds()
		p.sink.Emit(protocol.Event{Type: protocol.ToolUpdate, TurnID: turn, Tool: tool})
		p.sink.Emit(terminal)
	}()
	return nil
}

func (p *peer) bashDelta(frame object) {
	s := &p.shell
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.id == "" || frame["id"] != s.id {
		return
	}
	s.tail += stdio.Text(frame["delta"])
	const limit = 32 << 10
	if len(s.tail) > limit {
		s.tail = strings.ToValidUTF8(s.tail[len(s.tail)-limit:], "")
	}
	if time.Since(s.last) < 100*time.Millisecond {
		return
	}
	s.last = time.Now()
	p.sink.Emit(protocol.Event{Type: protocol.ToolUpdate, TurnID: s.turn, Tool: &protocol.Tool{ID: "bash-" + s.turn, Kind: "execute", Title: "bash", Status: "in_progress", Extra: object{"transient": true, "runtimeId": "pi"}, RawOutput: object{"output": s.tail}}})
}
