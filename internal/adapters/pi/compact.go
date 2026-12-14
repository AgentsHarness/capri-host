package pi

import (
	"context"
	"regexp"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

var titleBreaks = regexp.MustCompile(`[\r\n]+`)

func (Driver) Rename(ctx context.Context, session protocol.Peer, title string) (string, error) {
	p, ok := session.(*peer)
	if !ok {
		return "", protocol.ErrConflict
	}
	name := strings.TrimSpace(titleBreaks.ReplaceAllString(title, " "))
	if name == "" {
		return "", protocol.ErrInvalid
	}
	_, err := p.Call(ctx, object{"type": "set_session_name", "name": name})
	return name, err
}

func (p *peer) Compact(ctx context.Context, instructions string) (object, error) {
	command := object{"type": "compact"}
	if instructions != "" {
		command["customInstructions"] = instructions
	}
	return p.Call(ctx, command)
}

func compactionEvent(frame object) protocol.Event {
	data := &protocol.Compaction{Reason: stdio.Text(frame["reason"]), WillRetry: frame["willRetry"] == true}
	event := protocol.Event{Type: protocol.CompactStarted, Compaction: data}
	if frame["type"] == "compaction_start" || frame["type"] == "auto_compaction_start" {
		return event
	}
	result := stdio.Map(frame["result"])
	switch {
	case frame["aborted"] == true:
		event.Type = protocol.CompactCancelled
	case result == nil:
		event.Type, event.Text = protocol.CompactFailed, stdio.Text(frame["errorMessage"])
	default:
		event.Type = protocol.CompactCompleted
		data.TokensBefore, data.TokensAfter = count(result["tokensBefore"]), count(result["estimatedTokensAfter"])
		// Pi does not know actual context usage until the next assistant response.
		event.Context = &capri.ContextUsage{}
		if stdio.Map(result["usage"]) != nil {
			usage := usageOf(result)
			event.Usage = &usage
		}
	}
	return event
}
