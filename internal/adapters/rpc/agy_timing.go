package rpc

import (
	"cmp"
	"context"
	"path/filepath"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// agy 1.6 stores CortexStepMetadata separately from the full CortexStep
// protobuf. Only read the fields missing from ACP and transcript.jsonl.
func agyField(data []byte, field protowire.Number) []byte {
	for len(data) > 0 {
		num, typ, n := protowire.ConsumeTag(data)
		if n < 0 {
			return nil
		}
		data = data[n:]
		if num == field && typ == protowire.BytesType {
			value, _ := protowire.ConsumeBytes(data)
			return value
		}
		size := protowire.ConsumeFieldValue(num, typ, data)
		if size < 0 {
			return nil
		}
		data = data[size:]
	}
	return nil
}

func agyTimestamp(meta []byte, field protowire.Number) int64 {
	var ts timestamppb.Timestamp
	if proto.Unmarshal(agyField(meta, field), &ts) != nil || !ts.IsValid() {
		return 0
	}
	return ts.AsTime().UnixMilli()
}

func (d *Driver) agyConversationPath(id string) string {
	if !agyConversationID.MatchString(id) {
		return ""
	}
	path, err := d.agySummaryPath()
	if err != nil {
		return ""
	}
	return filepath.Join(filepath.Dir(path), "conversations", id+".db")
}

type agyCallTime struct {
	created, viewable, finished int64
}

// Missing databases, older schemas and incomplete writes must not block
// the authoritative transcript or ACP replay. Only use completed planner
// responses (type 15, status 3), never the time between adjacent steps.
func agyPlannerTimes(ctx context.Context, path string, thoughts bool, visit func(int, agyCallTime, []byte) bool) {
	if path == "" {
		return
	}
	db, err := archiveDB(path)
	if err != nil {
		return
	}
	defer db.Close()
	query := "SELECT idx, metadata, NULL FROM steps"
	if thoughts {
		query = "SELECT idx, metadata, step_payload FROM steps"
	}
	rows, err := db.QueryContext(ctx, query+" WHERE step_type=15 AND status=3 ORDER BY idx DESC")
	if err != nil {
		return
	}
	defer rows.Close()
	for rows.Next() {
		var idx int
		var meta, payload []byte
		if rows.Scan(&idx, &meta, &payload) != nil {
			continue
		}
		timing := agyCallTime{
			created:  agyTimestamp(meta, 1), // created_at
			viewable: agyTimestamp(meta, 6), // viewable_at
			finished: agyTimestamp(meta, 7), // finished_generating_at
		}
		if timing.created > 0 && timing.finished > timing.created && !visit(idx, timing, payload) {
			return
		}
	}
}

// Match ACP's visible thought text, never expose raw thinking or signatures
// from the native payload. Consume repeated text in reverse step order.
func (d *Driver) agyThoughtTimes(ctx context.Context, id string, since int64, texts []string) []protocol.ThoughtSpan {
	if len(texts) == 0 {
		return nil
	}
	pending := make(map[string][]int)
	for i, text := range texts {
		key := strings.TrimSpace(text)
		if key != "" {
			pending[key] = append(pending[key], i)
		}
	}
	spans := make([]protocol.ThoughtSpan, len(texts))
	agyPlannerTimes(ctx, d.agyConversationPath(id), true, func(idx int, call agyCallTime, payload []byte) bool {
		if call.created < since {
			return false
		}
		response := agyField(payload, 20)                       // planner_response
		key := strings.TrimSpace(string(agyField(response, 3))) // thinking
		matches := pending[key]
		if len(matches) == 0 {
			return true
		}
		last := len(matches) - 1
		var duration durationpb.Duration
		if proto.Unmarshal(agyField(response, 11), &duration) == nil && duration.IsValid() {
			ms := duration.AsDuration().Milliseconds() // thinking_duration
			if ms > 0 && ms <= call.finished-call.created {
				spans[matches[last]] = dshSpan(id, idx, call.created, call.created+ms)
			}
		}
		if last == 0 {
			delete(pending, key)
		} else {
			pending[key] = matches[:last]
		}
		return len(pending) > 0
	})
	return spans
}

func (d *Driver) stampAGYThoughts(ctx context.Context, id string, rows []object) {
	var texts []string
	var metas [][]object
	var previousID string
	var adjacent bool
	for _, row := range rows {
		params := stdio.Map(row["params"])
		update := stdio.Map(params["update"])
		if update["sessionUpdate"] != "agent_thought_chunk" {
			adjacent = false
			continue
		}
		messageID := stdio.Text(update["messageId"])
		if !adjacent || previousID != messageID {
			texts = append(texts, "")
			metas = append(metas, nil)
		}
		adjacent, previousID = true, messageID
		i := len(texts) - 1
		texts[i] += stdio.Text(stdio.Map(update["content"])["text"])
		metas[i] = append(metas[i], stdio.Map(params["_meta"]))
	}
	for i, span := range d.agyThoughtTimes(ctx, id, 0, texts) {
		if span.EndMs == 0 {
			continue
		}
		for _, meta := range metas[i] {
			span.Attach(meta)
		}
	}
}

// ACP streams deltas without an item clock. Close the visible block as soon
// as generation moves on, then reconcile it with agy's committed duration.
type agyThoughtStream struct {
	turn      string
	since     int64
	open      protocol.ThoughtSpan
	text      strings.Builder
	completed []string
}

func (p *peer) agyChunk(event *protocol.Event) {
	if event.Type == protocol.Text || event.Thought.ID != "" {
		p.closeAGYThought(event.TimestampMs)
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.dshBudget == nil {
		return
	}
	s := &p.dshBudget.agyThoughts
	if s.open.ID == "" {
		start := cmp.Or(event.TimestampMs, time.Now().UnixMilli())
		s.open = dshSpan(s.turn, len(s.completed), start, 0)
	}
	s.text.WriteString(event.Text)
	event.Thought = s.open
}

func (s *agyThoughtStream) close(now int64) protocol.Event {
	span := s.open
	s.completed = append(s.completed, s.text.String())
	s.text.Reset()
	s.open = protocol.ThoughtSpan{}
	if now > span.StartMs {
		span.EndMs = now
	}
	return protocol.Event{Type: protocol.Thought, TurnID: s.turn, Thought: span}
}

func (p *peer) closeAGYThought(stamp int64) {
	p.mu.Lock()
	b := p.dshBudget
	if b == nil || b.agyThoughts.open.ID == "" {
		p.mu.Unlock()
		return
	}
	event := b.agyThoughts.close(cmp.Or(stamp, time.Now().UnixMilli()))
	p.mu.Unlock()
	p.sink.Emit(event)
}

// Called after detaching the budget. Keep SQLite I/O off the ACP reader.
func (s *agyThoughtStream) finish(p *peer) {
	if s.open.ID != "" {
		p.sink.Emit(s.close(time.Now().UnixMilli()))
	}
	if len(s.completed) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	for i, span := range p.driver.agyThoughtTimes(ctx, p.id, s.since, s.completed) {
		if span.EndMs > 0 {
			span.ID = dshSpan(s.turn, i, 0, 0).ID
			p.sink.Emit(protocol.Event{Type: protocol.Thought, TurnID: s.turn, Thought: span})
		}
	}
}
