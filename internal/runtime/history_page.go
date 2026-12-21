package runtime

import (
	"context"
	"encoding/json"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/timeline"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// Offsets and prompt markers are append-only, just like the JSONL they
// describe. A reader can keep the captured slice headers after unlocking.
type replayIndex struct {
	ends    []int
	prompts []promptMarker
}

type promptMarker struct {
	seq         int
	id, preview string
}

func (idx *replayIndex) record(row map[string]any, end int) {
	seq := len(idx.ends)
	idx.ends = append(idx.ends, end)
	idx.recordPrompt(row, seq)
}

func (idx *replayIndex) recordPrompt(row map[string]any, seq int) {
	params, _ := row["params"].(map[string]any)
	update, _ := params["update"].(map[string]any)
	chunkMeta, _ := update["_meta"].(map[string]any)
	if update["sessionUpdate"] != "user_message_chunk" || chunkMeta["isInterjection"] == true {
		return
	}
	meta, _ := params["_meta"].(map[string]any)
	id, _ := meta["promptId"].(string)
	block, _ := update["content"].(map[string]any)
	text, _ := block["text"].(string)
	snippet := []rune(strings.TrimSpace(text))
	preview := string(snippet[:min(len(snippet), 120)])
	idx.prompts = append(idx.prompts, promptMarker{seq, id, preview})
}

func (idx *replayIndex) extend(tail replayIndex, byteOffset int) {
	base := len(idx.ends)
	for _, end := range tail.ends {
		idx.ends = append(idx.ends, byteOffset+end)
	}
	for _, prompt := range tail.prompts {
		prompt.seq += base
		idx.prompts = append(idx.prompts, prompt)
	}
}

func (idx replayIndex) decode(data []byte, seq int) (map[string]any, error) {
	start := 0
	if seq > 0 {
		start = idx.ends[seq-1]
	}
	var row map[string]any
	err := json.Unmarshal(data[start:idx.ends[seq]], &row)
	return row, err
}

// A prompt may have multiple content blocks, including across the pinned
// prefix/live boundary. Keep the last non-empty preview for the same ID.
func newHistoryPage(total int, prefix, live replayIndex) capri.UpdatesPage {
	page := capri.UpdatesPage{TotalCount: total}
	lastPrompt := ""
	add := func(prompts []promptMarker, base int) {
		for _, prompt := range prompts {
			if prompt.id != "" && prompt.id == lastPrompt {
				if prompt.preview != "" {
					page.PromptPreviews[len(page.PromptPreviews)-1] = prompt.preview
				}
				continue
			}
			lastPrompt = prompt.id
			page.PromptStarts = append(page.PromptStarts, base+prompt.seq)
			page.PromptPreviews = append(page.PromptPreviews, prompt.preview)
		}
	}
	add(prefix.prompts, 0)
	add(live.prompts, len(prefix.ends))
	return page
}

func historyWindow(page *capri.UpdatesPage, opts capri.SessionUpdatesOpts) (int, int) {
	start, end := timeline.Window(page.TotalCount, page.PromptStarts, opts)
	page.HasMore = end < page.TotalCount
	if opts.Detail == capri.DetailMeta {
		page.Projected = capri.DetailMeta
		return 0, 0
	}
	page.Updates = make([]any, 0, end-start)
	return start, end
}

func pageOf(rows []map[string]any, opts capri.SessionUpdatesOpts) capri.UpdatesPage {
	var idx replayIndex
	for seq, row := range rows {
		idx.recordPrompt(row, seq)
	}
	page := newHistoryPage(len(rows), idx, replayIndex{})
	start, end := historyWindow(&page, opts)
	for seq := start; seq < end; seq++ {
		rows[seq]["msgSeq"] = seq
		page.Updates = append(page.Updates, rows[seq])
	}
	timeline.ApplyUpdatesDetail(&page, opts)
	return page
}

func (prefix *archiveSnapshot) page(ctx context.Context, live []byte, index replayIndex, pending map[string]any, opts capri.SessionUpdatesOpts) (capri.UpdatesPage, error) {
	base := len(prefix.index.ends)
	total := base + len(index.ends)
	if pending != nil {
		total++
	}
	page := newHistoryPage(total, prefix.index, index)
	start, end := historyWindow(&page, opts)
	for seq := start; seq < end; seq++ {
		if err := ctx.Err(); err != nil {
			return capri.UpdatesPage{}, err
		}
		var row map[string]any
		var err error
		switch {
		case seq < base:
			row, err = prefix.index.decode(prefix.rows, seq)
		case seq-base < len(index.ends):
			row, err = index.decode(live, seq-base)
		default:
			row = pending
		}
		if err != nil {
			return capri.UpdatesPage{}, err
		}
		row["msgSeq"] = seq
		if opts.Detail == capri.DetailLite {
			page.OmittedBytes += int64(timeline.ProjectLiteEnvelope(row))
		}
		page.Updates = append(page.Updates, row)
	}
	if opts.Detail == capri.DetailLite {
		timeline.FinishLitePage(&page)
	}
	return page, nil
}
