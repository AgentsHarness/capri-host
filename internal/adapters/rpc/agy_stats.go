package rpc

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// agy reports uncached input separately. Capri includes cache reads and
// writes in input and counts reasoning as part of output.
func agyTokens(input, cached, written, output, thoughts int64) capri.Tokens {
	input += cached + written
	return capri.Tokens{InputTokens: input, CachedReadTokens: cached, CacheCreationTokens: written,
		OutputTokens: output, ReasoningTokens: thoughts, TotalTokens: input + output}
}

// Each usage_update carries the running total for this prompt. Only emit
// the new call, leaving context-only updates and repeat snapshots uncharged.
func (b *dshTurnBudget) agyUsageDelta(update object) *protocol.UsageDelta {
	meta := stdio.Map(stdio.Map(update["_meta"])["antigravity"])
	u := stdio.Map(meta["turnUsage"])
	if b == nil || u == nil {
		return nil
	}
	total := agyTokens(
		number(u["inputTokens"]), number(u["cachedReadTokens"]), number(u["cachedWriteTokens"]),
		number(u["outputTokens"]), number(u["thoughtTokens"]),
	)
	if supplied, ok := u["totalTokens"].(float64); ok && int64(supplied) != total.TotalTokens {
		return nil
	}
	prev := b.agyUsage
	delta := total
	delta.InputTokens -= prev.InputTokens
	delta.CachedReadTokens -= prev.CachedReadTokens
	delta.CacheCreationTokens -= prev.CacheCreationTokens
	delta.OutputTokens -= prev.OutputTokens
	delta.ReasoningTokens -= prev.ReasoningTokens
	delta.TotalTokens -= prev.TotalTokens
	if delta.TotalTokens <= 0 || delta.CachedReadTokens < 0 || delta.CacheCreationTokens < 0 ||
		delta.InputTokens < delta.CachedReadTokens+delta.CacheCreationTokens ||
		delta.ReasoningTokens < 0 || delta.OutputTokens < delta.ReasoningTokens {
		return nil
	}
	b.agyUsage = total
	delta.ModelCalls = 1
	return &protocol.UsageDelta{Tokens: delta}
}

// session/load omits call usage. Read the CLI transcript directly so stats
// remain available without resuming an agent or starting an ACP reader.
func (d *Driver) ArchiveStats(src protocol.HistorySource) (string, protocol.NativeStats) {
	if d.Kind != "agy" || !agyConversationID.MatchString(src.NativeID) {
		return "", nil
	}
	path, err := d.agySummaryPath()
	if err != nil {
		return "", nil
	}
	log := filepath.Join(filepath.Dir(path), "brain", src.NativeID, ".system_generated", "logs", "transcript.jsonl")
	return log, agyTranscript{db: d.agyConversationPath(src.NativeID)}
}

type agyTranscript struct{ db string }

// The CLI can commit timing metadata after appending the token counts.
func (a agyTranscript) StatsRevision() string {
	return fmt.Sprint(readAGYFileStamp(a.db), readAGYFileStamp(a.db+"-wal"))
}

type agyStep struct {
	Index                        int `json:"step_index"`
	Type, Status, Model, Content string
	Created                      string     `json:"created_at"`
	Input                        *int64     `json:"input_tokens"`
	Cached                       int64      `json:"cache_read_tokens"`
	Written                      int64      `json:"cache_write_tokens"`
	Output                       *int64     `json:"output_tokens"`
	Tools                        []struct{} `json:"tool_calls"`
}

func isAGYCompactUserInput(content string) bool {
	trimmed := strings.TrimSpace(content)
	if trimmed == "/compact" {
		return true
	}
	const openTag, closeTag = "<USER_REQUEST>", "</USER_REQUEST>"
	rest, ok := strings.CutPrefix(trimmed, openTag)
	if !ok {
		return false
	}
	body, _, ok := strings.Cut(rest, closeTag)
	return ok && strings.TrimSpace(body) == "/compact"
}

func (a agyTranscript) Statistics(ctx context.Context, src protocol.HistorySource, from, to int64) (protocol.Metrics, error) {
	m := protocol.NewMetrics(from, to)
	// AGY transcripts include reasoning tokens in output_tokens without a separate breakdown.
	m.ReasoningOmitted = true
	info, err := os.Lstat(src.File)
	if err != nil {
		return m, err
	}
	if !info.Mode().IsRegular() {
		return m, protocol.ErrInvalid
	}
	file, err := os.Open(src.File)
	if err != nil {
		return m, err
	}
	defer file.Close()
	calls := make(map[int]agyCallTime)
	agyPlannerTimes(ctx, a.db, false, func(index int, call agyCallTime, _ []byte) bool {
		calls[index] = call
		return true
	})
	var generatedMs, timedOutput, apiOutput int64
	var compactions int64
	var lastModel string
	var lastContextUsed *int64
	next := 0
	firstInTurn := false
	err = scanLog(ctx, io.LimitReader(file, src.Limit), func(line []byte) error {
		var step agyStep
		if json.Unmarshal(line, &step) != nil || step.Type == "" {
			m.Incomplete = true
			return nil
		}
		if step.Index != next {
			m.Incomplete = true
		}
		if step.Index < next {
			return nil
		}
		next = step.Index + 1
		switch step.Type {
		case "USER_INPUT":
			if !isAGYCompactUserInput(step.Content) {
				m.Stats.Turns++
				firstInTurn = true
			}
		case "PLANNER_RESPONSE":
			if step.Model != "" {
				lastModel = step.Model
			}
			m.Stats.Steps += int64(len(step.Tools))
			if step.Input == nil || step.Output == nil || *step.Input < 0 || *step.Output < 0 || step.Cached < 0 || step.Written < 0 {
				m.Incomplete = true
				return nil
			}
			tokens := agyTokens(*step.Input, step.Cached, step.Written, *step.Output, 0)
			u := tokens.TotalTokens
			lastContextUsed = &u
			created, _ := time.Parse(time.RFC3339, step.Created)
			if (from != 0 || to != 0) && (created.Unix() < m.Report.From || created.Unix() > m.Report.To) {
				return nil
			}
			tokens.ModelCalls = 1
			usage := protocol.UsageDelta{Tokens: tokens}
			// The transcript rounds created_at to seconds. Check it as well
			// as the step index in case a fork has replaced the native tail.
			if call, ok := calls[step.Index]; ok && created.Unix() == call.created/1000 {
				usage.APIDurationMs = call.finished - call.created
				apiOutput += tokens.OutputTokens
				if call.viewable >= call.created && call.finished > call.viewable && tokens.OutputTokens > 0 {
					generatedMs += call.finished - call.viewable
					timedOutput += tokens.OutputTokens
				}
			}
			m.Add(step.Model, usage, max(0, created.Unix()), firstInTurn)
			firstInTurn = false
		case "CHECKPOINT":
			created, _ := time.Parse(time.RFC3339, step.Created)
			inRange := (from == 0 && to == 0) || (created.Unix() >= m.Report.From && created.Unix() <= m.Report.To)
			if step.Status == "" || step.Status == "DONE" {
				lastContextUsed = nil
				if inRange {
					compactions++
				}
			}
			if !inRange || step.Input == nil || step.Output == nil || *step.Input < 0 || *step.Output < 0 || step.Cached < 0 || step.Written < 0 {
				return nil
			}
			tokens := agyTokens(*step.Input, step.Cached, step.Written, *step.Output, 0)
			tokens.ModelCalls = 1
			m.Add(cmp.Or(step.Model, lastModel), protocol.UsageDelta{Tokens: tokens}, max(0, created.Unix()), false)
		case "GENERIC":
			m.Stats.ToolDurationMs += agyToolDuration(step.Content)
		}
		return nil
	})
	m.SetTotals(m.Report.Total)
	m.Compactions = &compactions
	if from == 0 && to == 0 && lastContextUsed != nil {
		m.Stats.Context = &capri.ContextUsage{Used: lastContextUsed}
	}
	if generatedMs > 0 {
		m.Stats.TokensPerSec = float64(timedOutput) * 1000 / float64(generatedMs)
	} else if m.Stats.LLMDurationMs > 0 {
		// A single buffered chunk can have identical viewable and finish times.
		m.Stats.TokensPerSec = float64(apiOutput) * 1000 / float64(m.Stats.LLMDurationMs)
	}
	return m, err
}

func agyToolDuration(content string) int64 {
	first, rest, _ := strings.Cut(content, "\n")
	second, _, _ := strings.Cut(rest, "\n")
	start, err := time.Parse(time.RFC3339, strings.TrimPrefix(first, "Created At: "))
	if err != nil {
		return 0
	}
	end, err := time.Parse(time.RFC3339, strings.TrimPrefix(second, "Completed At: "))
	if err != nil || end.Before(start) {
		return 0
	}
	return end.Sub(start).Milliseconds()
}
