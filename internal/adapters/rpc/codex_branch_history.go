package rpc

import (
	"context"
	"errors"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

// A history cursor belongs to the native server. Never resume partway through
// a failed read using a different paging mode or a caller-supplied offset.
func codexHistoryPages(ctx context.Context, client *stdio.Client, method string, params object) ([]object, error) {
	params["sortDirection"] = "asc"
	return codexPages(ctx, client, method, params)
}

func codexPages(ctx context.Context, client *stdio.Client, method string, params object) ([]object, error) {
	params["limit"] = 50
	var rows []object
	seen := map[string]bool{}
	for {
		page, err := call(client, ctx, method, params)
		if err != nil {
			return rows, err
		}
		items, ok := page["data"].([]any)
		if !ok {
			return nil, protocol.ErrConflict
		}
		for _, item := range items {
			row := stdio.Map(item)
			if row == nil {
				return nil, protocol.ErrConflict
			}
			rows = append(rows, row)
		}
		if page["nextCursor"] == nil || page["nextCursor"] == "" {
			return rows, nil
		}
		cursor := stdio.Text(page["nextCursor"])
		if cursor == "" || seen[cursor] {
			return nil, protocol.ErrConflict
		}
		seen[cursor] = true
		params["cursor"] = cursor
	}
}

// Branch operations need the live server’s chronological view. Legacy
// threads may reject the first paged request.
func codexTurns(ctx context.Context, client *stdio.Client, id string) ([]object, error) {
	if id == "" {
		return nil, protocol.ErrInvalid
	}
	params := object{"threadId": id, "itemsView": "full"}
	turns, err := codexHistoryPages(ctx, client, "thread/turns/list", params)
	if err != nil {
		var rejection *stdio.Rejection
		if params["cursor"] != nil || !errors.As(err, &rejection) {
			return nil, err
		}
		result, err := call(client, ctx, "thread/read", object{"threadId": id, "includeTurns": true})
		if err != nil {
			return nil, err
		}
		thread := stdio.Map(result["thread"])
		rows, ok := thread["turns"].([]any)
		if thread["id"] != id || !ok || !codexRoot(thread) {
			return nil, protocol.ErrConflict
		}
		for _, row := range rows {
			turns = append(turns, stdio.Map(row))
		}
	}
	seen := map[string]bool{}
	for _, turn := range turns {
		turnID := stdio.Text(turn["id"])
		if turnID == "" || seen[turnID] {
			return nil, protocol.ErrConflict
		}
		seen[turnID] = true
		if turn["itemsView"] == "summary" || turn["itemsView"] == "notLoaded" {
			entries, err := codexHistoryPages(ctx, client, "thread/items/list", object{"threadId": id, "turnId": turnID})
			if err != nil {
				return nil, err
			}
			items := make([]any, 0, len(entries))
			for _, entry := range entries {
				if entry["turnId"] != turnID || stdio.Map(entry["item"]) == nil {
					return nil, protocol.ErrConflict
				}
				items = append(items, entry["item"])
			}
			turn["items"], turn["itemsView"] = items, "full"
		}
		if _, ok := turn["items"].([]any); !ok {
			return nil, protocol.ErrConflict
		}
	}
	return turns, nil
}
