package rpc

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"math"
	"net/http"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func (p *peer) codexSubmissions(ctx context.Context, input object) (any, error) {
	result, err := p.threadCall(ctx, "thread/queue/list", fields(input, "limit", "cursor"))
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		var rejection *stdio.Rejection
		if input["cursor"] == nil && errors.As(err, &rejection) && rejection.Code == -32600 &&
			strings.HasPrefix(rejection.Message, "thread "+p.id+" is not materialized yet;") {
			return object{"data": []any{}, "nextCursor": nil}, nil
		}
		return nil, err
	}
	return result, nil
}

func (p *peer) changeCodexSubmissions(ctx context.Context, input object) (any, error) {
	switch actionName(input) {
	case "add", "update":
		text := stdio.Text(input["text"])
		if strings.TrimSpace(text) == "" {
			return nil, protocol.ErrInvalid
		}
		params := object{"input": []object{{"type": "text", "text": text}}}
		if input["action"] == "update" {
			params["queuedSubmissionId"] = input["queuedSubmissionId"]
			return p.threadCall(ctx, "thread/queue/update", params)
		}
		id := "capri-queue-" + rand.Text()
		params["clientUserMessageId"] = id
		result, err := p.threadCall(ctx, "thread/queue/add", params)
		if err == nil && stdio.Map(result["queuedSubmission"])["clientUserMessageId"] != id {
			return nil, protocol.ErrConflict
		}
		return result, err
	case "delete":
		return p.threadCall(ctx, "thread/queue/delete", fields(input, "queuedSubmissionId"))
	case "reorder":
		if len(stdio.List(input["queuedSubmissionIds"])) == 0 {
			return nil, protocol.ErrInvalid
		}
		return p.threadCall(ctx, "thread/queue/reorder", fields(input, "queuedSubmissionIds"))
	}
	return nil, protocol.ErrInvalid
}

func (p *peer) prepareCodexSubmission(ctx context.Context, input object) (any, error) {
	rows, err := codexPages(ctx, p.client, "thread/queue/list", object{"threadId": p.id})
	if err != nil {
		return nil, err
	}
	id := stdio.Text(input["queuedSubmissionId"])
	for _, row := range rows {
		if id != "" && row["id"] != id {
			continue
		}
		prompt := protocol.Prompt{NativeSubmissionID: stdio.Text(row["id"]), MessageID: stdio.Text(row["clientUserMessageId"])}
		for _, item := range stdio.List(row["input"]) {
			block := codexUserBlock(stdio.Map(item))
			if block == nil {
				return nil, protocol.ErrUnsupported
			}
			prompt.Blocks = append(prompt.Blocks, capri.ContentBlock(block))
		}
		if len(prompt.Blocks) == 0 || prompt.NativeSubmissionID == "" {
			return nil, protocol.ErrConflict
		}
		return prompt, nil
	}
	return nil, protocol.ErrNotFound
}

func (p *peer) codexQueuedInput(item object) {
	id := stdio.Text(item["clientId"])
	if !strings.HasPrefix(id, "capri-queue-") || p.sink.Emit == nil {
		return
	}
	prompt := protocol.Prompt{ID: id, MessageID: id}
	for _, raw := range stdio.List(item["content"]) {
		if block := codexUserBlock(stdio.Map(raw)); block != nil {
			prompt.Blocks = append(prompt.Blocks, block)
		}
	}
	if len(prompt.Blocks) > 0 {
		// Codex may start a Capri queue entry without a turn/start RPC.
		p.mu.Lock()
		p.codex.readTurn = p.turn
		p.mu.Unlock()
		p.sink.Emit(protocol.Event{Type: protocol.NativeInput, Submission: &prompt})
	}
}

func (p *peer) readCodexTurns(ctx context.Context, input object) (any, error) {
	switch actionName(input) {
	case "samples":
		return p.streams.read(input, "sample")
	case "list":
		return p.codexHistoryPage(ctx, "thread/turns/list", fields(input, "cursor", "limit", "sortDirection", "itemsView", "deferImages"))
	case "items":
		params := fields(input, "cursor", "limit", "sortDirection", "turnId", "deferImages", "deferOutput")
		if id := stdio.Text(input["anchorItemId"]); id != "" {
			if params["cursor"] != nil || strings.TrimSpace(stdio.Text(params["turnId"])) == "" {
				return nil, protocol.ErrInvalid
			}
			params["cursor"] = object{"type": "item", "itemId": id}
		}
		return p.codexHistoryPage(ctx, "thread/items/list", params)
	case "read":
		return p.threadCall(ctx, "thread/items/read", fields(input, "turnId", "itemIds", "deferImages", "deferOutput"))
	case "image":
		return p.readCodexImage(ctx, input)
	case "terminals":
		return p.threadCall(ctx, "thread/backgroundTerminals/list", fields(input, "cursor", "limit"))
	case "collaboration":
		return call(p.client, ctx, "collaborationMode/list", object{})
	}
	return nil, protocol.ErrInvalid
}

func (p *peer) readCodexImage(ctx context.Context, input object) (object, error) {
	index, ok := input["index"].(float64)
	if !ok || index < 0 || index > math.MaxUint32 || math.Trunc(index) != index ||
		strings.TrimSpace(stdio.Text(input["turnId"])) == "" || strings.TrimSpace(stdio.Text(input["itemId"])) == "" {
		return nil, protocol.ErrInvalid
	}
	result, err := p.threadCall(ctx, "thread/images/read", fields(input, "turnId", "itemId", "index", "sourceKey"))
	if err != nil {
		return nil, err
	}
	// Codex returns a data URL for attachments and raw base64 for generated images.
	encoded := stdio.Text(result["result"])
	if result["url"] != nil {
		block := codexUserBlock(object{"type": "image", "url": result["url"]})
		encoded = stdio.Text(block["data"])
	}
	data, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil || len(data) == 0 {
		return nil, protocol.ErrUnsupported
	}
	mime := http.DetectContentType(data)
	switch mime {
	case "image/png", "image/jpeg", "image/webp", "image/gif":
		file := object{"name": "image." + strings.TrimPrefix(mime, "image/"), "mime": mime, "base64": encoded}
		return object{"media": []object{file}}, nil
	}
	return nil, protocol.ErrUnsupported
}

func (p *peer) changeCodexTurn(ctx context.Context, input object) (any, error) {
	switch actionName(input) {
	case "settings", "attach":
		p.mu.Lock()
		turn := p.turn
		p.mu.Unlock()
		if turn == "" {
			return nil, protocol.ErrNotFound
		}
		if input["action"] == "attach" {
			return p.threadCall(ctx, "thread/environment/attach", object{"turnId": turn, "environmentId": input["environmentId"], "cwd": p.cwd})
		}
		params := fields(input, "model", "effort", "serviceTier", "summary", "approvalsReviewer")
		if len(params) == 0 {
			return nil, protocol.ErrInvalid
		}
		params["turnId"] = turn
		return p.threadCall(ctx, "turn/settings/update", params)
	case "prediction":
		return p.requestPrediction(ctx, stdio.Text(input["sourceTurnId"]), input["generationTrigger"] == "catch_up")
	case "clean":
		p.codex.terminalWatch.read.Lock()
		defer p.codex.terminalWatch.read.Unlock()
		result, err := p.threadCall(ctx, "thread/backgroundTerminals/clean", object{})
		if err == nil {
			p.codexTerminated("")
		}
		return result, err
	case "guardianReview":
		return p.threadCall(ctx, "thread/guardianReview", fields(input, "toolCall", "rootEvidence"))
	case "guardianApprove":
		return p.threadCall(ctx, "thread/approveGuardianDeniedAction", fields(input, "event"))
	}
	return nil, protocol.ErrInvalid
}
