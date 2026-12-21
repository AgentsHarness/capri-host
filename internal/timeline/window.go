package timeline

import "github.com/AgentsHarness/capri-hub/wire/session"

// Window returns [start,end) in the full timeline, before lite folding.
// TurnIndex selects whole turns. Negative offsets count from the end.
func Window(total int, prompts []int, opts session.SessionUpdatesOpts) (int, int) {
	if opts.TurnIndex != nil {
		count := min(*opts.TurnIndex, len(prompts))
		if count <= 0 {
			return total, total
		}
		return prompts[len(prompts)-count], total
	}
	start, end := 0, total
	if opts.Offset != nil {
		offset := *opts.Offset
		if offset < 0 {
			offset += int64(total)
		}
		start = int(max(int64(0), min(offset, int64(total))))
	}
	if opts.Limit != nil {
		end = start + min(total-start, max(0, *opts.Limit))
	}
	return start, end
}
