package pi

import (
	"context"
	"errors"
	"net/http"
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
	res, err := p.Call(ctx, command)
	if err != nil {
		var rejected *stdio.Rejection
		if errors.As(err, &rejected) {
			return nil, mapPiCompactRejection(rejected)
		}
		return nil, err
	}
	return res, nil
}

// Pi returns an explicit RPC rejection for business preconditions (e.g. session
// too small, already compacted, invalid instructions). Classify those as 4xx so
// the HTTP layer never reports a live agent refusal as 502 Bad Gateway.
func mapPiCompactRejection(rejected *stdio.Rejection) error {
	if errors.Is(rejected, protocol.ErrSessionInUse) {
		return protocol.ErrSessionInUse
	}
	msg := stdio.RedactText(rejected.Message)
	lower := strings.ToLower(msg)
	switch {
	case strings.Contains(lower, "invalid"):
		return &protocol.HTTPError{Code: http.StatusBadRequest, Msg: msg}
	case strings.Contains(lower, "nothing to compact"),
		strings.Contains(lower, "too small"),
		strings.Contains(lower, "already compact"),
		strings.Contains(lower, "no messages"),
		strings.Contains(lower, "cannot compact"),
		strings.Contains(lower, "no model"),
		strings.Contains(lower, "busy"),
		strings.Contains(lower, "streaming"),
		strings.Contains(lower, "cancel"),
		strings.Contains(lower, "abort"):
		return &protocol.HTTPError{Code: http.StatusConflict, Msg: msg}
	default:
		return &stdio.Rejection{Code: rejected.Code, Message: msg}
	}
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
