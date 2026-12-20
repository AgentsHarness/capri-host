package rpc

import (
	"context"
	"crypto/rand"
	"errors"
	"path/filepath"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

func (p *peer) readCodexMemory(ctx context.Context, input object) (any, error) {
	switch actionName(input) {
	case "read":
		return p.threadCall(ctx, "thread/memory/read", object{})
	case "status":
		return call(p.client, ctx, "memory/status", fields(input, "minConsolidatedThreads"))
	}
	return nil, protocol.ErrInvalid
}

func (p *peer) changeCodexMemory(ctx context.Context, input object) (any, error) {
	switch actionName(input) {
	case "mode":
		if input["mode"] != "enabled" && input["mode"] != "disabled" {
			return nil, protocol.ErrInvalid
		}
		return p.threadCall(ctx, "thread/memoryMode/set", fields(input, "mode"))
	case "reset":
		return call(p.client, ctx, "memory/reset", object{})
	case "compress":
		return call(p.client, ctx, "rollout/compress", object{})
	}
	return nil, protocol.ErrInvalid
}

func (p *peer) readCodexProjects(ctx context.Context, input object) (any, error) {
	switch actionName(input) {
	case "list":
		return call(p.client, ctx, "project/list", fields(input, "cursor", "limit", "sortKey", "sortDirection"))
	case "read":
		return call(p.client, ctx, "project/read", fields(input, "projectId"))
	case "sections":
		return call(p.client, ctx, "threadSection/list", fields(input, "cursor", "limit"))
	}
	return nil, protocol.ErrInvalid
}

func (p *peer) changeCodexProjects(ctx context.Context, input object) (any, error) {
	switch actionName(input) {
	case "create", "import", "update":
		params := fields(input, "name", "metadata")
		if _, ok := input["roots"]; ok {
			roots := []object{}
			for _, value := range stdio.List(input["roots"]) {
				path := stdio.Text(value)
				if !filepath.IsAbs(path) {
					return nil, protocol.ErrInvalid
				}
				roots = append(roots, object{"path": filepath.Clean(path)})
			}
			if len(roots) == 0 {
				return nil, protocol.ErrInvalid
			}
			params["roots"] = roots
		}
		if input["action"] == "update" {
			params["projectId"] = input["projectId"]
			return call(p.client, ctx, "project/update", params)
		}
		if params["roots"] == nil {
			params["roots"] = []object{{"path": p.cwd}}
		}
		params["idempotencyKey"] = rand.Text()
		if input["action"] == "import" {
			params["threads"] = []string{p.id}
			return call(p.client, ctx, "project/import", params)
		}
		return call(p.client, ctx, "project/create", params)
	case "move":
		return call(p.client, ctx, "project/move", fields(input, "projectId", "beforeProjectId"))
	case "delete":
		return call(p.client, ctx, "project/delete", fields(input, "projectId"))
	case "assign":
		project := strings.TrimSpace(stdio.Text(input["projectId"]))
		if project == "" {
			return nil, protocol.ErrInvalid
		}
		return p.threadCall(ctx, "thread/metadata/update", object{"projectId": project})
	case "createSection", "updateSection":
		params := fields(input, "name")
		if appearance := fields(input, "icon", "color"); len(appearance) > 0 {
			params["appearance"] = appearance
		}
		if input["action"] == "createSection" {
			return call(p.client, ctx, "threadSection/create", params)
		}
		params["sectionId"] = input["sectionId"]
		return call(p.client, ctx, "threadSection/update", params)
	case "deleteSection":
		return call(p.client, ctx, "threadSection/delete", fields(input, "sectionId"))
	case "moveSection":
		return p.threadCall(ctx, "thread/section/move", fields(input, "sectionId", "beforeThreadId"))
	}
	return nil, protocol.ErrInvalid
}

// Before the first user message, Codex has no rollout. Some history methods
// report method-not-found in that state. Only the turns endpoint distinguishes
// a new thread from a server that actually lacks those methods.
func (p *peer) codexHistoryPage(ctx context.Context, method string, params object) (object, error) {
	page, err := p.threadCall(ctx, method, params)
	if err == nil || params["cursor"] != nil || params["turnId"] != nil {
		return page, err
	}
	check := err
	if method != "thread/turns/list" && missingRPCMethod(err) {
		_, check = p.threadCall(ctx, "thread/turns/list", object{"limit": 1, "itemsView": "notLoaded"})
	}
	var rejection *stdio.Rejection
	if !errors.As(check, &rejection) || rejection.Code != -32600 ||
		!strings.HasPrefix(rejection.Message, "thread "+p.id+" is not materialized yet;") {
		return nil, err
	}
	empty := object{"data": []any{}, "nextCursor": nil}
	if method == "thread/metadata/list" {
		empty["unavailableTurnIds"] = []any{}
	}
	return empty, nil
}

func (p *peer) readCodexContext(ctx context.Context, input object) (any, error) {
	switch actionName(input) {
	case "overview":
		result, err := p.threadCall(ctx, "thread/read", object{"includeTurns": false})
		if err != nil {
			return nil, err
		}
		thread := stdio.Map(result["thread"])
		info := fields(thread, "name", "preview", "createdAt", "updatedAt", "status", "source", "gitInfo", "projectId", "sectionId", "memoryMode", "modelProvider", "agentRole")
		if section := stdio.Map(thread["section"]); section != nil {
			info["sectionId"], info["sectionName"] = section["id"], section["name"]
		}
		info["readState"] = result["readState"]
		return info, nil
	case "occurrences":
		return p.codexOccurrences(ctx, input)
	case "metadata":
		return p.codexHistoryPage(ctx, "thread/metadata/list", fields(input, "cursor", "limit", "turnId"))
	case "attachments":
		return p.threadCall(ctx, "thread/attachment/list", fields(input, "cursor", "limit"))
	case "owners":
		return call(p.client, ctx, "thread/attachmentOwner/list", fields(input, "cursor", "limit", "attachmentType", "identityKey", "archived"))
	case "timeline":
		return p.codexHistoryPage(ctx, "thread/timeline/list", fields(input, "cursor", "limit"))
	case "loaded":
		return call(p.client, ctx, "thread/loaded/list", fields(input, "cursor", "limit"))
	}
	return nil, protocol.ErrInvalid
}

func (p *peer) updateCodexReadState(ctx context.Context, revision, action string) (object, error) {
	return p.threadCall(ctx, "thread/readState/update", object{
		"expectedRevision": revision, "operation": object{"type": action},
	})
}

// Called under peer.mu. A short turn can finish before its start reply
// identifies it as ours. In that case consume the receipt on the reply.
func (p *peer) trackCodexRead(turn string) {
	if turn != "" && turn == p.codex.completedTurn {
		p.markCodexTurnRead()
		return
	}
	p.codex.readTurn = turn
}

// Called under peer.mu. Never wait on the notification reader or retry
// with a newer revision that might belong to another client.
func (p *peer) markCodexTurnRead() {
	revision := p.codex.readRevision
	p.codex.readTurn, p.codex.readRevision = "", ""
	if revision == "" {
		return
	}
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_, _ = p.updateCodexReadState(ctx, revision, "read")
	}()
}

func (p *peer) changeCodexContext(ctx context.Context, input object) (any, error) {
	switch actionName(input) {
	case "git":
		git := fields(input, "sha", "branch", "originUrl")
		if len(git) == 0 {
			return nil, protocol.ErrInvalid
		}
		return p.threadCall(ctx, "thread/metadata/update", object{"gitInfo": git})
	case "read", "unread":
		result, err := p.threadCall(ctx, "thread/read", object{"includeTurns": false})
		if err != nil {
			return nil, err
		}
		revision := stdio.Text(stdio.Map(result["readState"])["revision"])
		if revision == "" {
			return nil, protocol.ErrUnsupported
		}
		return p.updateCodexReadState(ctx, revision, actionName(input))
	case "addAttachment":
		return p.threadCall(ctx, "thread/attachment/add", fields(input, "attachmentType", "identityKey", "payload"))
	case "removeAttachment":
		return p.threadCall(ctx, "thread/attachment/remove", fields(input, "attachmentType", "identityKey"))
	case "settings":
		params := fields(input, "serviceTier", "summary", "disabledPluginIds", "multiAgentMode", "personality", "approvalsReviewer")
		if len(params) == 0 {
			return nil, protocol.ErrInvalid
		}
		return p.threadCall(ctx, "thread/settings/update", params)
	case "inject":
		items := stdio.List(input["items"])
		if len(items) == 0 {
			return nil, protocol.ErrInvalid
		}
		return p.threadCall(ctx, "thread/inject_items", object{"items": items})
	case "plan":
		return p.threadCall(ctx, "thread/prepareApprovedPlan", fields(input, "markdown", "attachmentPath"))
	}
	return nil, protocol.ErrInvalid
}
