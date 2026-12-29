package grok

import (
	"cmp"
	"context"
	"fmt"
	"strconv"

	"github.com/AgentsHarness/capri-host/internal/grokapi"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// SearchHistory serves /api/session/search via Grok's native full-text index.
func (d *Driver) SearchHistory(ctx context.Context, query string, limit int) ([]capri.NativeSessionHit, bool, error) {
	if d.Bridge == nil {
		return nil, false, protocol.ErrUnsupported
	}
	params := map[string]any{"query": query, "limit": limit, "includeContent": true}
	raw, err := d.XaiCall(ctx, "x.ai/session/search", params)
	if err != nil {
		return nil, false, &protocol.MethodError{Method: "_x.ai/session/search", Err: err}
	}
	body, _ := raw.(map[string]any)
	if nested, ok := body["result"].(map[string]any); ok {
		body = nested
	}
	bootstrapping, _ := body["bootstrapping"].(bool)
	rows, _ := body["results"].([]any)
	hidden := d.archivedIDs()
	hits := make([]capri.NativeSessionHit, 0, len(rows))
	for _, item := range rows {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		sid, _ := m["sessionId"].(string)
		if sid == "" || hidden[sid] {
			continue
		}
		cwd, _ := m["cwd"].(string)
		title, _ := m["title"].(string)
		summary, _ := m["summary"].(string)
		snippet, _ := m["snippet"].(string)
		hits = append(hits, capri.NativeSessionHit{
			SessionID: sid,
			RuntimeID: "grok",
			Cwd:       cwd,
			Summary:   cmp.Or(title, summary),
			UpdatedAt: searchTimestamp(m["updatedAt"]),
			Snippet:   snippet,
		})
	}
	return hits, bootstrapping, nil
}

func searchTimestamp(v any) string {
	switch t := v.(type) {
	case string:
		return t
	case float64:
		if t > 0 {
			return strconv.FormatInt(int64(t), 10)
		}
	case int64:
		if t > 0 {
			return strconv.FormatInt(t, 10)
		}
	case nil:
		return ""
	default:
		return fmt.Sprint(t)
	}
	return ""
}

// Bind the side question to the tab that submitted it.
func (d *Driver) handleBtw(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body struct {
		Question string `json:"question"`
	}
	if err := req.Decode(&body); err != nil {
		return nil, err
	}
	if body.Question == "" {
		return nil, badRequest("需要 question")
	}
	params := sessionKey(grokapi.WireSessionID, req.SessionID)
	params["question"] = body.Question
	return d.xaiCall(ctx, "x.ai/btw", params)
}
