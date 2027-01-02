package rpc

import (
	"encoding/json"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	"github.com/AgentsHarness/capri-host/internal/runtime"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func TestAGYUsageDeltas(t *testing.T) {
	var events []protocol.Event
	p := &peer{driver: &Driver{Kind: "agy"}, dshBudget: &dshTurnBudget{}, sink: protocol.Sink{Emit: func(e protocol.Event) { events = append(events, e) }}}
	emit := func(input, cached, output, thought, total float64) {
		usage := object{"inputTokens": input, "cachedReadTokens": cached, "outputTokens": output, "thoughtTokens": thought, "totalTokens": total}
		p.acpEvent("session/update", object{"update": object{"sessionUpdate": "usage_update", "used": float64(12949), "size": float64(1048576), "_meta": object{"antigravity": object{"turnUsage": usage}}}}, nil)
	}
	// Two real agy calls in the same prompt. The second report includes the first.
	emit(3155, 9643, 93, 48, 12891)
	emit(5334, 20392, 114, 64, 25840)
	emit(5334, 20392, 114, 64, 25840)
	emit(3155, 9643, 93, 48, 12891)
	p.dshBudget = &dshTurnBudget{}
	emit(100, 0, 10, 4, 110)
	p.dshBudget = nil
	emit(100, 0, 10, 4, 110)
	if len(events) != 6 || events[0].Usage == nil || events[0].Usage.InputTokens != 12798 || events[0].Usage.ModelCalls != 1 {
		t.Fatal(events)
	}
	if delta := events[1].Usage; delta == nil || delta.InputTokens != 12928 || delta.OutputTokens != 21 || delta.TotalTokens != 12949 || delta.CachedReadTokens != 10749 || delta.ReasoningTokens != 16 || delta.ModelCalls != 1 {
		t.Fatal(delta)
	}
	if events[2].Usage != nil || events[3].Usage != nil || events[4].Usage == nil || events[4].Usage.TotalTokens != 110 || events[5].Usage != nil || *events[5].Context.Used != 12949 {
		t.Fatal("repeat or idle usage charged, or new turn lost")
	}
}

func TestAGYSessionStatsAndUsage(t *testing.T) {
	ctx := t.Context()
	home, cwd := t.TempDir(), t.TempDir()
	t.Setenv("USERPROFILE", home)
	d := &Driver{Kind: "agy", Bin: "must-not-launch", Env: []string{"HOME=" + home}}
	const native = "38519240-81d6-47ca-8af6-8ea5c97dbcf8"
	id := d.ArchiveID(native)
	base := filepath.Join(home, ".gemini", "antigravity-cli")
	uri := url.URL{Scheme: "file", Path: "/" + strings.TrimPrefix(filepath.ToSlash(cwd), "/")}
	raw, _ := json.Marshal([]string{uri.String()})
	run := fixtureDB(t, filepath.Join(base, "conversation_summaries.db"))
	run(`CREATE TABLE conversation_summaries(conversation_id,workspace_uris,title,preview,last_modified_time,step_count,parent_conversation_id,nesting_depth,app_data_dir)`)
	run(`INSERT INTO conversation_summaries VALUES(?,?,'Test','example','',4,'',0,'antigravity-cli')`, native, string(raw))
	path := filepath.Join(base, "brain", native, ".system_generated", "logs", "transcript.jsonl")
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	write := func(data string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	const data = `{"step_index":0,"type":"USER_INPUT"}
{"step_index":1,"type":"PLANNER_RESPONSE","created_at":"1970-01-01T00:00:10Z","model":"alpha","input_tokens":3155,"cache_read_tokens":9643,"output_tokens":93,"tool_calls":[{"name":"run_command"}]}
{"step_index":2,"type":"GENERIC","content":"Created At: 2026-12-24T22:23:19+08:00\nCompleted At: 2026-12-24T22:23:20+08:00\nCommand exited with code 0."}
{"step_index":3,"type":"PLANNER_RESPONSE","created_at":"1970-01-01T00:00:30Z","model":"alpha","input_tokens":2179,"cache_read_tokens":10749,"output_tokens":21}
`
	write(data)
	host := runtime.New(runtime.Config{Dir: t.TempDir()}, d)
	defer host.Shutdown()
	if _, _, _, err := host.ListSessions(ctx); err != nil {
		t.Fatal(err)
	}
	stats, err := host.SessionStats(ctx, cwd, id)
	if err != nil || stats.Turns != 1 || stats.ModelCalls != 2 || stats.Steps != 1 || stats.ToolDurationMs != 1000 || stats.TotalTokens != 25840 || stats.InputTokens != 25726 || stats.OutputTokens != 114 || stats.CachedReadTokens != 20392 || stats.CacheHitRate != 20392.0/25726.0 || stats.UsageIsIncomplete || stats.CostUSD != nil || stats.UsageSeq == nil {
		t.Fatal(stats, err)
	}
	if _, err := host.SessionStats(ctx, t.TempDir(), id); err == nil {
		t.Fatal("accepted foreign workspace")
	}
	if stats.TokensPerSec != 0 {
		t.Fatal("inferred speed from tool or message timestamps", stats)
	}
	// The transcript stays unchanged while agy commits completed steps.
	steps := fixtureDB(t, filepath.Join(base, "conversations", native+".db"))
	steps("CREATE TABLE steps(idx INTEGER PRIMARY KEY, step_type, status, metadata BLOB, step_payload BLOB)")
	// Protobuf timestamps in seconds: created=10, viewable=12, finished=15.
	steps("INSERT INTO steps VALUES(1,15,3,X'0a02080a18023202080c3a02080f',NULL)")
	steps("INSERT INTO steps VALUES(3,15,3,X'0a02081e32ff',NULL)")
	stats, err = host.SessionStats(ctx, cwd, id)
	if err != nil || stats.TokensPerSec != 31 || stats.LLMDurationMs != 5000 || stats.OutputTokens != 114 {
		t.Fatal("untimed calls must not inflate the numerator", stats, err)
	}
	// Second call: created=30, viewable=31, finished=32. Ignore the tool gap.
	steps("UPDATE steps SET metadata=X'0a02081e3202081f3a020820' WHERE idx=3")
	stats, err = host.SessionStats(ctx, cwd, id)
	if err != nil || stats.TokensPerSec != 28.5 || stats.LLMDurationMs != 7000 {
		t.Fatal("expected 114 tokens over four seconds of generation", stats, err)
	}
	steps("UPDATE steps SET metadata=X'0a02080a3202080f3a02080f' WHERE idx=1")
	steps("UPDATE steps SET status=1 WHERE idx=3")
	stats, err = host.SessionStats(ctx, cwd, id)
	if err != nil || stats.TokensPerSec != 18.6 || stats.LLMDurationMs != 5000 {
		t.Fatal("buffered response should use only the completed call's duration", stats, err)
	}
	const more = `{"step_index":4,"type":"USER_INPUT"}
{"step_index":5,"type":"PLANNER_RESPONSE","model":"beta","input_tokens":30,"cache_write_tokens":50,"output_tokens":20}
`
	write(data + more)
	result, err := host.SessionUsage(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	usage := result.(capri.Usage)
	if usage.TotalTokens != 25940 || usage.Turns != 2 || usage.ModelCalls != 3 || usage.ModelUsage["alpha"].TotalTokens != 25840 || usage.ModelUsage["beta"].InputTokens != 80 || usage.ModelUsage["beta"].CacheCreationTokens != 50 || usage.CostUSDTicks != nil {
		t.Fatal(usage)
	}
	write(data + more + "broken\n" + more)
	stats, err = host.SessionStats(ctx, cwd, id)
	if err != nil || !stats.UsageIsIncomplete || stats.TotalTokens != 25940 || stats.Turns != 2 {
		t.Fatal(stats, err)
	}
	if _, reader := d.ArchiveStats(protocol.HistorySource{NativeID: "../other"}); reader != nil {
		t.Fatal("accepted invalid id")
	}
}

func TestAGYCompactStatsAndContext(t *testing.T) {
	ctx := t.Context()
	home, cwd := t.TempDir(), t.TempDir()
	t.Setenv("USERPROFILE", home)
	d := &Driver{Kind: "agy", Bin: "must-not-launch", Env: []string{"HOME=" + home}}
	const native = "48519240-81d6-47ca-8af6-8ea5c97dbcf9"
	id := d.ArchiveID(native)
	base := filepath.Join(home, ".gemini", "antigravity-cli")
	uri := url.URL{Scheme: "file", Path: "/" + strings.TrimPrefix(filepath.ToSlash(cwd), "/")}
	raw, _ := json.Marshal([]string{uri.String()})
	run := fixtureDB(t, filepath.Join(base, "conversation_summaries.db"))
	run(`CREATE TABLE conversation_summaries(conversation_id,workspace_uris,title,preview,last_modified_time,step_count,parent_conversation_id,nesting_depth,app_data_dir)`)
	run(`INSERT INTO conversation_summaries VALUES(?,?,'Compact','example','',4,'',0,'antigravity-cli')`, native, string(raw))
	path := filepath.Join(base, "brain", native, ".system_generated", "logs", "transcript.jsonl")
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	write := func(data string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	const compacted = `{"step_index":0,"type":"USER_INPUT","content":"<USER_REQUEST>\nhello\n</USER_REQUEST>"}
{"step_index":1,"type":"PLANNER_RESPONSE","created_at":"2027-01-01T20:52:09Z","model":"gemini-4-neon-xhigh","input_tokens":4267,"cache_read_tokens":486813,"output_tokens":514}
{"step_index":2,"type":"USER_INPUT","content":"<USER_REQUEST>\n/compact\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\n</ADDITIONAL_METADATA>"}
{"step_index":3,"type":"CHECKPOINT","status":"DONE","created_at":"2027-01-01T21:05:21Z","input_tokens":3621,"cache_read_tokens":489033,"output_tokens":4400}
`
	write(compacted)
	host := runtime.New(runtime.Config{Dir: t.TempDir()}, d)
	defer host.Shutdown()
	if _, _, _, err := host.ListSessions(ctx); err != nil {
		t.Fatal(err)
	}
	stats, err := host.SessionStats(ctx, cwd, id)
	if err != nil {
		t.Fatal(err)
	}
	// /compact must not count as a user turn; CHECKPOINT tokens are billed, and
	// context occupancy is unknown until the next PLANNER_RESPONSE.
	if stats.Turns != 1 || stats.ModelCalls != 2 || stats.TotalTokens != 491594+497054 || stats.Context != nil {
		t.Fatalf("unexpected post-compact stats: %+v", stats)
	}
	usageRaw, err := host.SessionUsage(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	usage := usageRaw.(capri.Usage)
	if usage.Turns != 1 || usage.ModelUsage["gemini-4-neon-xhigh"].TotalTokens != 491594+497054 {
		t.Fatalf("unexpected post-compact usage: %+v", usage)
	}
	// After the next reply, context reflects the new compacted occupancy and
	// SessionDetails exposes CompactionCount == 1.
	const afterReply = compacted + `{"step_index":4,"type":"USER_INPUT","content":"<USER_REQUEST>\ncheck\n</USER_REQUEST>"}
{"step_index":5,"type":"PLANNER_RESPONSE","created_at":"2027-01-01T21:06:27Z","model":"gemini-4-neon-xhigh","input_tokens":19168,"cache_read_tokens":0,"output_tokens":307}
`
	write(afterReply)
	stats, err = host.SessionStats(ctx, cwd, id)
	if err != nil {
		t.Fatal(err)
	}
	if stats.Turns != 2 || stats.Context == nil || stats.Context.Used == nil || *stats.Context.Used != 19475 {
		t.Fatalf("unexpected stats after reply: %+v", stats)
	}
	detailsRaw, err := host.SessionDetails(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	details := detailsRaw.(capri.Details)
	if details.Context == nil || details.Context.CompactionCount == nil || *details.Context.CompactionCount != 1 {
		t.Fatalf("expected CompactionCount=1, got %+v", details.Context)
	}
}

func TestAGYThoughtTiming(t *testing.T) {
	home := t.TempDir()
	t.Setenv("USERPROFILE", home)
	d := &Driver{Kind: "agy", Env: []string{"HOME=" + home}}
	const native = "38519240-81d6-47ca-8af6-8ea5c97dbcf8"
	steps := fixtureDB(t, filepath.Join(home, ".gemini", "antigravity-cli", "conversations", native+".db"))
	steps("CREATE TABLE steps(idx INTEGER PRIMARY KEY, step_type, status, metadata BLOB, step_payload BLOB)")
	// Both planner responses contain "abc", with 2s and 3s thinking_duration.
	steps("INSERT INTO steps VALUES(1,15,3,X'0a02080a3a02080f',X'a201091a036162635a020802')")
	steps("INSERT INTO steps VALUES(3,15,3,X'0a02081e3a020823',X'a201091a036162635a020803')")
	var events []protocol.Event
	budget := &dshTurnBudget{agyThoughts: agyThoughtStream{turn: "turn", since: 20000}}
	p := &peer{driver: d, id: native, dshBudget: budget, sink: protocol.Sink{Emit: func(e protocol.Event) { events = append(events, e) }}}
	var rows []object
	emit := func(kind, text string) {
		update := object{"sessionUpdate": kind, "content": object{"type": "text", "text": text}}
		params := object{"update": update, "_meta": object{"agentTimestampMs": float64(30000 + 500*len(rows))}}
		rows = append(rows, object{"params": params})
		p.acpEvent("session/update", params, nil)
	}
	emit("agent_thought_chunk", "a")
	emit("agent_thought_chunk", "bc")
	emit("agent_message_chunk", "answer")
	emit("agent_thought_chunk", "unrelated")
	emit("tool_call", "tool")
	emit("agent_thought_chunk", "abc")
	if len(events) != 8 || events[0].Thought.ID == "" || events[0].Thought != events[1].Thought ||
		events[2].Thought.ID != events[0].Thought.ID || events[2].Text != "" || events[2].Thought.EndMs-events[0].Thought.StartMs != 1000 ||
		events[3].Type != protocol.Text || events[5].Thought.ID != events[4].Thought.ID || events[5].Thought.EndMs == 0 ||
		events[6].Type != protocol.ToolCall || events[7].Thought.ID == events[0].Thought.ID {
		t.Fatal("thoughts must close before the answer or tool", events)
	}
	budget.agyThoughts.finish(p)
	if len(events) != 10 || events[8].Thought.ID != events[7].Thought.ID || events[9].Thought.ID != events[7].Thought.ID ||
		events[9].Thought.StartMs != 30000 || events[9].Thought.EndMs != 33000 {
		t.Fatal("final thought missing or matched an earlier turn", events)
	}
	d.stampAGYThoughts(t.Context(), native, rows)
	meta := func(i int) object { return rows[i]["params"].(object)["_meta"].(object) }
	if meta(0)["thoughtEndMs"] != int64(12000) || meta(0)["thoughtId"] != meta(1)["thoughtId"] ||
		meta(3)["thoughtStartMs"] != nil || meta(5)["thoughtEndMs"] != int64(33000) || meta(0)["thoughtId"] == meta(5)["thoughtId"] {
		t.Fatal("replay attached the wrong native duration", rows)
	}
}
