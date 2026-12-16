package rpc

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

// Simulate a server that advertises an incomplete turn even when the caller
// asked for full items. An unsupported first page can fall back to thread/read,
// but a failed continuation must never silently return truncated history.
func TestCodexBranchHistory(t *testing.T) {
	if os.Getenv("CAPRI_BRANCH_FIXTURE") == "1" {
		scanner := bufio.NewScanner(os.Stdin)
		encoder := json.NewEncoder(os.Stdout)
		for scanner.Scan() {
			var frame object
			if json.Unmarshal(scanner.Bytes(), &frame) != nil {
				return
			}
			params := stdio.Map(frame["params"])
			id := params["threadId"]
			turn := object{"id": "one", "itemsView": "full", "items": []any{object{"type": "userMessage"}}}
			response := object{"id": frame["id"]}
			switch frame["method"] {
			case "thread/read":
				if params["includeTurns"] != true {
					return
				}
				if id == "foreign" {
					id = "another"
				}
				response["result"] = object{"thread": object{"id": id, "turns": []any{turn}}}
			case "thread/turns/list":
				if params["itemsView"] != "full" || params["sortDirection"] != "asc" {
					return
				}
				switch {
				case id == "legacy" || id == "foreign" || id == "partial" && params["cursor"] != nil:
					response["error"] = object{"message": "no page"}
				case params["cursor"] == nil || id == "repeat":
					response["result"] = object{"data": []any{turn}, "nextCursor": "page-2"}
				case params["cursor"] == "page-2":
					response["result"] = object{"data": []any{object{"id": "two", "itemsView": "summary", "items": []any{}}}}
				default:
					return
				}
			case "thread/items/list":
				if params["turnId"] != "two" || params["sortDirection"] != "asc" {
					return
				}
				entry := object{"turnId": "two", "item": object{"type": "userMessage"}}
				if id == "mixed" {
					entry["turnId"] = "one"
				}
				page := object{"data": []any{entry}, "nextCursor": "next-item"}
				if params["cursor"] == "next-item" {
					entry["item"] = object{"type": "agentMessage", "text": "complete"}
					delete(page, "nextCursor")
				}
				response["result"] = page
			default:
				return
			}
			if encoder.Encode(response) != nil {
				return
			}
		}
		return
	}
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	client, err := stdio.Spawn(bin, t.TempDir(), []string{"CAPRI_BRANCH_FIXTURE=1"}, []string{"-test.run=^TestCodexBranchHistory$"}, func(*stdio.Client, object) {})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	rows, err := codexTurns(ctx, client, "all")
	if err != nil || len(rows) != 2 || rows[0]["id"] != "one" || rows[1]["itemsView"] != "full" {
		t.Fatal(rows, err)
	}
	items := stdio.List(rows[1]["items"])
	if len(items) != 2 || stdio.Map(items[1])["text"] != "complete" {
		t.Fatal(items)
	}
	if rows, err := codexTurns(ctx, client, "legacy"); err != nil || len(rows) != 1 || rows[0]["id"] != "one" {
		t.Fatal(rows, err)
	}
	for _, id := range []string{"foreign", "repeat", "mixed"} {
		if _, err := codexTurns(ctx, client, id); !errors.Is(err, protocol.ErrConflict) {
			t.Fatalf("%s: %v", id, err)
		}
	}
	if rows, err := codexTurns(ctx, client, "partial"); err == nil || len(rows) != 0 {
		t.Fatal("partial page accepted", rows, err)
	}
}
