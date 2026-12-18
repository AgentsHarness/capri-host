package rpc

import (
	"context"
	"errors"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

func missingRPCMethod(err error) bool {
	var rejected *stdio.Rejection
	return errors.As(err, &rejected) && rejected.Code == -32601
}

type codexSearch struct {
	client  *stdio.Client
	id      string
	updates chan []protocol.HistoryMatch
}

// The shared stdout reader must never wait for a browser. The final search
// response includes all results, even if a slow caller missed a preview.
func (d *Driver) codexSearchPartial(client *stdio.Client, params object) {
	d.mu.RLock()
	search := d.search
	d.mu.RUnlock()
	if search == nil || client != search.client || params["requestId"] != search.id {
		return
	}
	rows := stdio.List(params["data"])
	if hits := d.codexMatches(rows[:min(len(rows), 100)]); len(hits) > 0 {
		select {
		case search.updates <- hits:
		default:
		}
	}
}

func (d *Driver) streamCodexSearch(ctx context.Context, client *stdio.Client, frame object, partial func([]protocol.HistoryMatch)) (object, error) {
	search := &codexSearch{client: client, updates: make(chan []protocol.HistoryMatch, 1)}
	wait, err := client.BeginTrackedCall(ctx, frame, func(id string) {
		search.id = id
		d.mu.Lock()
		d.search = search
		d.mu.Unlock()
	})
	defer func() { d.mu.Lock(); d.search = nil; d.mu.Unlock() }()
	if err != nil {
		return nil, err
	}
	var result object
	finished := make(chan struct{})
	go func() {
		result, err = wait(ctx)
		close(finished)
	}()
	for {
		select {
		case hits := <-search.updates:
			partial(hits)
		case <-finished:
			return result, err
		}
	}
}

func (d *Driver) searchCodexHistory(ctx context.Context, client *stdio.Client, params object, partial func([]protocol.HistoryMatch)) (object, error) {
	for _, method := range []string{"thread/search/stream", "thread/search"} {
		frame := object{"jsonrpc": "2.0", "method": method, "params": params}
		var result object
		var err error
		if partial != nil && method == "thread/search/stream" {
			result, err = d.streamCodexSearch(ctx, client, frame, partial)
		} else {
			result, err = client.Call(ctx, frame)
		}
		if ctx.Err() != nil {
			// A cancelled search should release the native search worker too.
			cancelCtx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			_, _ = call(client, cancelCtx, method+"/cancel", object{"requestId": frame["id"]})
			return nil, ctx.Err()
		}
		if !missingRPCMethod(err) {
			return result, err
		}
	}
	return nil, protocol.ErrUnsupported
}

func codexMessageText(item object) string {
	if item["type"] == "agentMessage" {
		return stdio.Text(item["text"])
	}
	if item["type"] != "userMessage" {
		return ""
	}
	var text []string
	for _, content := range stdio.List(item["content"]) {
		block := stdio.Map(content)
		if block["type"] == "text" {
			text = append(text, stdio.Text(block["text"]))
		}
	}
	return strings.Join(text, "\n")
}

func (p *peer) codexOccurrences(ctx context.Context, input object) (object, error) {
	query := strings.TrimSpace(stdio.Text(input["searchTerm"]))
	limit := number(input["limit"])
	if query == "" || len(query) > 65536 || limit < 0 || limit > 100 {
		return nil, protocol.ErrInvalid
	}
	if limit == 0 {
		limit = 20
	}
	cursor := stdio.Text(input["cursor"])
	offset := 0
	if token, fallback := strings.CutPrefix(cursor, "local:"); fallback {
		n, err := strconv.Atoi(token)
		if err != nil || n < 0 {
			return nil, protocol.ErrInvalid
		}
		offset = n
	} else {
		result, err := p.threadCall(ctx, "thread/searchOccurrences", fields(input, "searchTerm", "cursor", "limit"))
		if !missingRPCMethod(err) || cursor != "" {
			for _, raw := range stdio.List(result["data"]) {
				if hit := stdio.Map(raw); stdio.Text(hit["turnId"]) != "" {
					hit["branchEntryId"] = branchEntryID(p.id, stdio.Text(hit["turnId"]))
				}
			}
			return result, err
		}
	}
	// Some app-server versions publish the method but explicitly return -32601.
	// Use the same chronological, visible messages as the branch picker.
	turns, err := codexTurns(ctx, p.client, p.id)
	if err != nil {
		return nil, err
	}
	result, err := findOccurrences(ctx, turns, query, offset, int(limit))
	rows, _ := result["data"].([]object)
	for _, hit := range rows {
		hit["branchEntryId"] = branchEntryID(p.id, stdio.Text(hit["turnId"]))
	}
	return result, err
}

func findOccurrences(ctx context.Context, turns []object, query string, offset, limit int) (object, error) {
	pattern, err := regexp.Compile("(?i)" + regexp.QuoteMeta(query))
	if err != nil {
		return nil, protocol.ErrInvalid
	}
	data := []object{}
	seen := 0
	for _, turn := range turns {
		for _, raw := range stdio.List(turn["items"]) {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			item := stdio.Map(raw)
			message := codexMessageText(item)
			for start := 0; start < len(message); {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				match := pattern.FindStringIndex(message[start:])
				if match == nil {
					break
				}
				left, right := start+match[0], start+match[1]
				start = right
				if seen < offset {
					seen++
					continue
				}
				if len(data) == limit {
					return object{"data": data, "nextCursor": "local:" + strconv.Itoa(seen)}, nil
				}
				seen++
				lo, hi := max(0, left-160), min(len(message), right+160)
				for lo < left && !utf8.RuneStart(message[lo]) {
					lo++
				}
				for hi < len(message) && !utf8.RuneStart(message[hi]) {
					hi++
				}
				data = append(data, object{
					"turnId": turn["id"], "itemId": item["id"], "snippet": message[lo:hi],
					"snippetMatchRange": object{"start": len(utf16.Encode([]rune(message[lo:left]))), "end": len(utf16.Encode([]rune(message[lo:right])))},
				})
			}
		}
	}
	return object{"data": data, "nextCursor": nil}, nil
}
