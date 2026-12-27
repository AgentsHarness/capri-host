package grok

import (
	"context"

	"github.com/AgentsHarness/capri-host/internal/grokapi"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

// handleSessionSearch — {query, cwd?, limit?, offset?, includeContent?}
func (d *Driver) handleSessionSearch(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body struct {
		Query          string `json:"query"`
		Cwd            string `json:"cwd"`
		Limit          *int   `json:"limit"`
		Offset         *int   `json:"offset"`
		IncludeContent *bool  `json:"includeContent"`
	}
	if err := req.Decode(&body); err != nil {
		return nil, err
	}
	if body.Query == "" {
		return nil, badRequest("需要 query")
	}
	params := map[string]any{"query": body.Query}
	if body.Cwd != "" {
		params["cwd"] = body.Cwd
	}
	if body.Limit != nil {
		params["limit"] = *body.Limit
	}
	if body.Offset != nil {
		params["offset"] = *body.Offset
	}
	if body.IncludeContent != nil {
		params["includeContent"] = *body.IncludeContent
	}
	return d.xaiCall(ctx, "x.ai/session/search", params)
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
