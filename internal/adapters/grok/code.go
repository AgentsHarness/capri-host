package grok

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

// These methods either return an object directly or an ExtMethodResult.
// Hunk actions can also report success=false inside a successful RPC.
func (d *Driver) nativeObject(ctx context.Context, method string, params map[string]any) (map[string]any, error) {
	raw, err := d.XaiCall(ctx, method, params)
	if err != nil {
		return nil, &protocol.MethodError{Method: "_" + method, Err: err}
	}
	obj, _ := raw.(map[string]any)
	for {
		if failure := obj["error"]; failure != nil && failure != false && failure != "" {
			if detail, ok := failure.(map[string]any); ok && detail["message"] != nil {
				failure = detail["message"]
			}
			return nil, errors.New(stdio.RedactText(fmt.Sprint(failure)))
		}
		if obj == nil || obj["success"] == false || obj["ok"] == false {
			return nil, protocol.ErrConflict
		}
		nested, ok := obj["result"].(map[string]any)
		if !ok {
			return obj, nil
		}
		obj = nested
	}
}

func (d *Driver) objectReply(ctx context.Context, method string, params map[string]any) (map[string]any, error) {
	value, err := d.nativeObject(ctx, method, params)
	if err != nil {
		return nil, err
	}
	return map[string]any{"ok": true, "result": value}, nil
}

func (d *Driver) changes(write bool) protocol.ProviderHandler {
	return func(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
		var input struct {
			Action, Path, Source, HunkID, Decision string
			PromptIndex                            *uint32
			Comment, CommentID, Text, Side         string
			StartLine, EndLine                     uint32
		}
		if req.Decode(&input) != nil {
			return nil, protocol.ErrInvalid
		}
		p := sessionKey("sessionId", req.SessionID)
		if input.Path != "" && !filepath.IsAbs(input.Path) {
			if !filepath.IsLocal(input.Path) {
				return nil, protocol.ErrInvalid
			}
			input.Path = filepath.Join(req.SessionCwd, input.Path)
		}
		if !write {
			switch input.Action {
			case "summary", "files", "contents", "hunks":
			default:
				return nil, protocol.ErrInvalid
			}
			if input.Action == "hunks" {
				switch input.Source {
				case "", "all":
				case "agent", "external":
				default:
					return nil, protocol.ErrInvalid
				}
				if input.Source == "agent" {
					unloaded, err := d.CheckUnloadedSession(req.SessionID, req.SessionCwd)
					if err != nil {
						return nil, err
					}
					if unloaded {
						return map[string]any{"ok": true, "result": map[string]any{"hunks": []any{}}}, nil
					}
				}
			}
			release, err := d.ReserveSessionAction(ctx, req.SessionID, req.SessionCwd)
			if err != nil {
				return nil, err
			}
			defer release()
			switch input.Action {
			case "summary":
				return d.objectReply(ctx, "x.ai/hunk-tracker/get-summary", p)
			case "files":
				return d.objectReply(ctx, "x.ai/hunk-tracker/get-files", p)
			case "contents":
				return d.objectReply(ctx, "x.ai/hunk-tracker/get-all-file-contents", p)
			case "hunks":
				if input.Path != "" {
					p["path"] = input.Path
				}
				if input.Source == "agent" || input.Source == "external" {
					p["source"] = input.Source
				}
				return d.objectReply(ctx, "x.ai/hunk-tracker/get-hunks", p)
			}
		}
		switch input.Action {
		case "comment":
			if input.PromptIndex == nil || input.Path == "" || input.StartLine == 0 || input.EndLine < input.StartLine ||
				strings.TrimSpace(input.Comment) == "" || input.Side != "" && input.Side != "old" && input.Side != "new" {
				return nil, protocol.ErrInvalid
			}
			p["promptIndex"], p["comment"] = *input.PromptIndex, input.Comment
			citation := map[string]any{"path": input.Path, "startLine": input.StartLine, "endLine": input.EndLine, "text": input.Text}
			if input.Side != "" {
				citation["side"] = input.Side
			}
			p["citation"] = citation
			return d.objectReply(ctx, "x.ai/review/comment", p)
		case "deleteComment":
			if input.CommentID == "" {
				return nil, protocol.ErrInvalid
			}
			p["commentId"] = input.CommentID
			return d.objectReply(ctx, "x.ai/review/comment/delete", p)
		}
		if input.Decision != "accept" && input.Decision != "reject" {
			return nil, protocol.ErrInvalid
		}
		p["action"] = input.Decision
		switch input.Action {
		case "hunk":
			if input.HunkID == "" {
				return nil, protocol.ErrInvalid
			}
			p["hunkId"] = input.HunkID
			return d.objectReply(ctx, "x.ai/hunk-tracker/hunk-action", p)
		case "file":
			if input.Path == "" {
				return nil, protocol.ErrInvalid
			}
			p["path"] = input.Path
			return d.objectReply(ctx, "x.ai/hunk-tracker/file-action", p)
		case "turn":
			if input.PromptIndex == nil {
				return nil, protocol.ErrInvalid
			}
			p["promptIndex"] = *input.PromptIndex
			return d.objectReply(ctx, "x.ai/hunk-tracker/turn-action", p)
		case "all":
			return d.objectReply(ctx, "x.ai/hunk-tracker/all-action", p)
		}
		return nil, protocol.ErrInvalid
	}
}

type codeRequest struct {
	Action, Path, Query, Symbol, Text, Model            string
	Row, Column, Limit, MaxFiles                        uint32
	IncludeGlobs, ExcludeGlobs                          []string
	CaseInsensitive, WholeWord, IsRegex, IncludeIgnored bool
	DirsOnly, Hidden, TokenOnly, IncludeAI              bool
}

func (d *Driver) code(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var input codeRequest
	if req.Decode(&input) != nil || input.Path != "" && !filepath.IsLocal(input.Path) {
		return nil, protocol.ErrInvalid
	}
	p := map[string]any{"cwd": req.SessionCwd, "sessionId": req.SessionID}
	switch input.Action {
	case "fuzzy":
		return d.fuzzyFiles(ctx, p, input)
	case "content":
		if input.Query == "" {
			return nil, protocol.ErrInvalid
		}
		p["pattern"], p["caseInsensitive"], p["wholeWord"], p["isRegex"] = input.Query, input.CaseInsensitive, input.WholeWord, input.IsRegex
		p["respectGitignore"] = !input.IncludeIgnored
		if len(input.IncludeGlobs) > 0 {
			p["includeGlobs"] = input.IncludeGlobs
		}
		if len(input.ExcludeGlobs) > 0 {
			p["excludeGlobs"] = input.ExcludeGlobs
		}
		if input.Limit > 0 {
			p["maxMatches"] = input.Limit
		}
		if input.MaxFiles > 0 {
			p["maxFiles"] = input.MaxFiles
		}
		return d.objectReply(ctx, "x.ai/search/content", p)
	case "status":
		return d.objectReply(ctx, "x.ai/code/status", p)
	case "definitions", "references":
		if input.Symbol == "" {
			return nil, protocol.ErrInvalid
		}
		p["symbol"] = input.Symbol
		if input.Path != "" {
			p["contextPath"] = input.Path
		}
		if input.Action == "definitions" {
			return d.objectReply(ctx, "x.ai/code/find-definitions", p)
		}
		return d.objectReply(ctx, "x.ai/code/find-references", p)
	case "gotoDefinition", "gotoReferences":
		if input.Path == "" || input.Row == 0 || input.Column == 0 {
			return nil, protocol.ErrInvalid
		}
		p["path"], p["row"], p["column"] = input.Path, input.Row, input.Column
		if input.Action == "gotoDefinition" {
			return d.objectReply(ctx, "x.ai/code/goto-definition", p)
		}
		return d.objectReply(ctx, "x.ai/code/goto-references", p)
	case "suggest":
		if input.Text == "" || input.Limit == 0 {
			return nil, protocol.ErrInvalid
		}
		// Grok's cursor is a UTF-8 byte offset, even for a non-ASCII prefix.
		p["text"], p["cursor"], p["generation"], p["limit"] = input.Text, len(input.Text), 1, input.Limit
		p["tokenOnly"], p["includeAi"] = input.TokenOnly, input.IncludeAI
		if input.Model != "" {
			p["aiModel"] = input.Model
		}
		return d.objectReply(ctx, "x.ai/suggest", p)
	case "suggestPrompt":
		p["generation"] = 1
		if input.Model != "" {
			p["model"] = input.Model
		}
		return d.objectReply(ctx, "x.ai/suggestPrompt", p)
	}
	return nil, protocol.ErrInvalid
}

// A short-lived native search per request keeps concurrent panels independent.
// The change reply is only an acknowledgment. Matches come on the status rail.
func (d *Driver) fuzzyFiles(ctx context.Context, p map[string]any, input codeRequest) (map[string]any, error) {
	if input.Query == "" {
		return nil, protocol.ErrInvalid
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	p["requestId"] = rand.Text()
	p["hidden"] = input.Hidden
	if input.Path != "" {
		p["root"] = input.Path
	}
	opened, err := d.nativeObject(ctx, "x.ai/search/fuzzy/open", p)
	if err != nil {
		return nil, err
	}
	id, _ := opened["searchId"].(string)
	if id == "" || opened["sessionId"] != p["sessionId"] {
		return nil, protocol.ErrConflict
	}
	defer func() {
		cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer stop()
		_, _ = d.XaiCall(cleanup, "x.ai/search/fuzzy/close", map[string]any{"searchId": id})
	}()
	events, unsubscribe := d.Subscribe()
	defer unsubscribe()
	change := map[string]any{"searchId": id, "query": input.Query, "dirsOnly": input.DirsOnly}
	if input.Limit > 0 {
		change["limit"] = input.Limit
	}
	if _, err := d.nativeObject(ctx, "x.ai/search/fuzzy/change", change); err != nil {
		return nil, err
	}
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case event, ok := <-events:
			if !ok {
				return nil, protocol.ErrConflict
			}
			if event["type"] != "search_fuzzy_status" {
				continue
			}
			status, _ := event["params"].(map[string]any)
			if status["searchId"] == id && status["sessionId"] == p["sessionId"] && status["done"] == true {
				return map[string]any{"ok": true, "result": map[string]any{"matches": status["matches"], "total": status["total"]}}, nil
			}
		}
	}
}
