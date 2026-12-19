package rpc

import (
	"fmt"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	"github.com/AgentsHarness/capri-host/internal/timeline"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func TestCodexImageViewReplay(t *testing.T) {
	home := t.TempDir()
	driver := &Driver{Kind: "codex", Env: []string{"CODEX_HOME=" + home, "CODEX_SQLITE_HOME=" + home}}
	path := filepath.Join(home, "sessions", "rollout-2026-01-01T00-00-00-main.jsonl")
	log := fmt.Sprintf(`{"type":"session_meta","payload":{"id":"main","cwd":%q,"source":"cli"}}
{"type":"event_msg","payload":{"type":"task_started","turn_id":"turn"}}
{"type":"event_msg","payload":{"type":"user_message","message":"inspect"}}
{"type":"response_item","payload":{"type":"custom_tool_call","name":"exec","call_id":"batch"}}
{"type":"event_msg","payload":{"type":"item_completed","turn_id":"turn","item":{"type":"ImageView","id":"exec-a","path":"file:///tmp/a.png"}}}
{"type":"event_msg","payload":{"type":"item_completed","turn_id":"turn","item":{"type":"ImageView","id":"exec-b","path":"file:///tmp/b.jpg"}}}
{"type":"response_item","payload":{"type":"custom_tool_call_output","call_id":"other","output":[{"type":"input_image","image_url":"data:image/png;base64,ZA=="},{"type":"input_image","image_url":"data:image/png;base64,ZA=="}]}}
{"type":"response_item","payload":{"type":"custom_tool_call_output","call_id":"batch","output":[{"type":"input_text","text":"private"},{"type":"input_image","image_url":"data:image/png;base64,YQ=="},{"type":"input_image","image_url":"data:image/jpeg;base64,Yg=="}]}}
{"type":"response_item","payload":{"type":"custom_tool_call","name":"exec","call_id":"ambiguous"}}
{"type":"event_msg","payload":{"type":"item_completed","turn_id":"turn","item":{"type":"ImageView","id":"exec-missing","path":"file:///tmp/local.png"}}}
{"type":"response_item","payload":{"type":"custom_tool_call_output","call_id":"ambiguous","output":[{"type":"input_image","image_url":"data:image/png;base64,ZA=="},{"type":"input_image","image_url":"data:image/png;base64,ZQ=="}]}}
{"type":"response_item","payload":{"type":"function_call","name":"view_image","call_id":"direct"}}
{"type":"event_msg","payload":{"type":"item_completed","turn_id":"turn","item":{"type":"ImageView","id":"direct","path":"file:///tmp/c.png"}}}
{"type":"response_item","payload":{"type":"function_call_output","call_id":"other","output":[{"type":"input_image","image_url":"data:image/png;base64,ZA=="}]}}
{"type":"response_item","payload":{"type":"function_call_output","call_id":"direct","output":[{"type":"input_image","image_url":"data:image/png;base64,Yw=="}]}}
{"type":"event_msg","payload":{"type":"task_complete"}}
`, home)
	archiveFile(t, path+".zst", compressedFixture(t, log))
	source := protocol.HistorySource{ID: driver.ArchiveID("main"), NativeID: "main", Cwd: home}
	check := func(t *testing.T) {
		history, err := driver.Replay(t.Context(), source)
		if err != nil {
			t.Fatal(err)
		}
		want := map[string]object{
			"exec-a":       {"type": "image", "mimeType": "image/png", "data": "YQ=="},
			"exec-b":       {"type": "image", "mimeType": "image/jpeg", "data": "Yg=="},
			"direct":       {"type": "image", "mimeType": "image/png", "data": "Yw=="},
			"exec-missing": nil,
		}
		var page capri.UpdatesPage
		for index, row := range history {
			row["msgSeq"] = index
			page.Updates = append(page.Updates, row)
			update := stdio.Map(stdio.Map(row["params"])["update"])
			if update["sessionUpdate"] != "tool_call_update" {
				continue
			}
			id := stdio.Text(update["toolCallId"])
			image := stdio.Map(update["rawOutput"])
			if expected, ok := want[id]; !ok || !reflect.DeepEqual(image, expected) {
				t.Fatal(update)
			}
			delete(want, id)
		}
		if len(want) > 0 {
			t.Fatal("missing images", want)
		}
		timeline.ApplyUpdatesDetail(&page, capri.SessionUpdatesOpts{Detail: capri.DetailLite})
		reads := 0
		for _, row := range page.Updates {
			update := stdio.Map(stdio.Map(stdio.Map(row)["params"])["update"])
			if update["kind"] != "read" {
				continue
			}
			reads++
			mark := stdio.Map(stdio.Map(update["_meta"])["lite"])
			omitted, ok := mark["omitted"].(int)
			available := update["toolCallId"] != "exec-missing"
			if !ok || (omitted > 0) != available || stdio.Map(update["rawOutput"])["data"] != nil || mark["msgSeqEnd"] == nil {
				t.Fatal(update)
			}
		}
		if reads != 4 {
			t.Fatal("unexpected lite read count", reads)
		}
	}
	t.Run("rollout", check)
	history := fixtureDB(t, filepath.Join(home, "thread_history_1.sqlite"))
	history("CREATE TABLE thread_turns(thread_id,turn_id,rollout_ordinal,status,error_json,started_at,completed_at,duration_ms)")
	history("CREATE TABLE thread_items(thread_id,turn_id,rollout_ordinal,item_json,started_at_ms,completed_at_ms)")
	history("INSERT INTO thread_turns VALUES ('main','turn',0,'completed',NULL,10,20,NULL)")
	for index, id := range []string{"exec-a", "exec-b", "exec-missing", "direct"} {
		history("INSERT INTO thread_items VALUES ('main','turn',?,?,NULL,NULL)", index, fmt.Sprintf(`{"type":"imageView","id":%q,"path":"/tmp/gone"}`, id))
	}
	t.Run("projection", check)
}
