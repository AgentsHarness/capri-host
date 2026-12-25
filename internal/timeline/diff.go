package timeline

import (
	"fmt"
	"strings"
)

type DiffKind uint8

const (
	DiffEqual DiffKind = iota
	DiffDelete
	DiffInsert
)

type DiffOp struct {
	Kind DiffKind
	Text string
}

// myersMaxD bounds the worst-case O(D^2) trace memory on pathological
// rewrites of huge generated files while covering all normal code edits.
const myersMaxD = 2000

// SplitDiffLines splits text into lines, dropping a single trailing newline
// so line counts match standard unified diff and frontend simpleDiffLines.
func SplitDiffLines(s string) []string {
	if s == "" {
		return nil
	}
	return strings.Split(strings.TrimSuffix(s, "\n"), "\n")
}

// DiffLines computes a line-level shortest edit script after stripping any
// common prefix and suffix. If edit distance exceeds myersMaxD, it falls back
// to deleting the trimmed middle of oldLines and inserting that of newLines,
// preserving unchanged prefix and suffix lines.
func DiffLines(oldLines, newLines []string) []DiffOp {
	m, n := len(oldLines), len(newLines)
	if m == 0 && n == 0 {
		return nil
	}
	prefix := 0
	for prefix < m && prefix < n && oldLines[prefix] == newLines[prefix] {
		prefix++
	}
	suffix := 0
	for suffix < m-prefix && suffix < n-prefix && oldLines[m-1-suffix] == newLines[n-1-suffix] {
		suffix++
	}

	midA := oldLines[prefix : m-suffix]
	midB := newLines[prefix : n-suffix]

	var middle []DiffOp
	if len(midA) == 0 {
		middle = make([]DiffOp, len(midB))
		for i, line := range midB {
			middle[i] = DiffOp{Kind: DiffInsert, Text: line}
		}
	} else if len(midB) == 0 {
		middle = make([]DiffOp, len(midA))
		for i, line := range midA {
			middle[i] = DiffOp{Kind: DiffDelete, Text: line}
		}
	} else {
		middle = myersDiff(midA, midB)
	}

	out := make([]DiffOp, 0, prefix+len(middle)+suffix)
	for i := 0; i < prefix; i++ {
		out = append(out, DiffOp{Kind: DiffEqual, Text: oldLines[i]})
	}
	out = append(out, middle...)
	for i := m - suffix; i < m; i++ {
		out = append(out, DiffOp{Kind: DiffEqual, Text: oldLines[i]})
	}
	return out
}

func myersDiff(a, b []string) []DiffOp {
	n, m := len(a), len(b)
	maxD := min(n+m, myersMaxD)
	offset := maxD
	v := make([]int, 2*maxD+1)
	trace := make([][]int, 0, min(maxD+1, 64))

	foundD := -1
	for d := 0; d <= maxD; d++ {
		snap := make([]int, 2*d+1)
		copy(snap, v[offset-d:offset+d+1])
		trace = append(trace, snap)
		for k := -d; k <= d; k += 2 {
			var x int
			if k == -d || (k != d && v[offset+k-1] < v[offset+k+1]) {
				x = v[offset+k+1]
			} else {
				x = v[offset+k-1] + 1
			}
			y := x - k
			for x < n && y < m && a[x] == b[y] {
				x++
				y++
			}
			v[offset+k] = x
			if x >= n && y >= m {
				foundD = d
				break
			}
		}
		if foundD >= 0 {
			break
		}
	}

	if foundD < 0 {
		out := make([]DiffOp, 0, n+m)
		for _, line := range a {
			out = append(out, DiffOp{Kind: DiffDelete, Text: line})
		}
		for _, line := range b {
			out = append(out, DiffOp{Kind: DiffInsert, Text: line})
		}
		return out
	}

	rev := make([]DiffOp, 0, max(n, m)+foundD)
	x, y := n, m
	for d := foundD; d > 0; d-- {
		prev := trace[d]
		k := x - y
		var prevK int
		if k == -d || (k != d && prev[(k-1)+d] < prev[(k+1)+d]) {
			prevK = k + 1
		} else {
			prevK = k - 1
		}
		prevX := prev[prevK+d]
		prevY := prevX - prevK
		for x > prevX && y > prevY {
			x--
			y--
			rev = append(rev, DiffOp{Kind: DiffEqual, Text: a[x]})
		}
		if x == prevX {
			y--
			rev = append(rev, DiffOp{Kind: DiffInsert, Text: b[y]})
		} else {
			x--
			rev = append(rev, DiffOp{Kind: DiffDelete, Text: a[x]})
		}
	}
	for x > 0 && y > 0 {
		x--
		y--
		rev = append(rev, DiffOp{Kind: DiffEqual, Text: a[x]})
	}

	for i, j := 0, len(rev)-1; i < j; i, j = i+1, j-1 {
		rev[i], rev[j] = rev[j], rev[i]
	}
	return rev
}

// DiffCounts returns the exact (insertions, deletions) line counts between
// oldText and newText.
func DiffCounts(oldText, newText string) (ins, del int) {
	switch {
	case oldText == "" && newText == "":
		return 0, 0
	case oldText == "":
		return len(SplitDiffLines(newText)), 0
	case newText == "":
		return 0, len(SplitDiffLines(oldText))
	}
	for _, op := range DiffLines(SplitDiffLines(oldText), SplitDiffLines(newText)) {
		switch op.Kind {
		case DiffInsert:
			ins++
		case DiffDelete:
			del++
		}
	}
	return ins, del
}

// UnifiedPatch builds a standard unified diff with up to contextLines of
// unchanged context around each changed hunk, along with exact insertion and
// deletion counts.
func UnifiedPatch(path, oldText, newText string, contextLines int) (string, int, int) {
	if oldText == "" && newText == "" {
		return "", 0, 0
	}
	oldLines := SplitDiffLines(oldText)
	newLines := SplitDiffLines(newText)
	if len(oldLines) == 0 {
		ops := make([]DiffOp, len(newLines))
		for i, line := range newLines {
			ops[i] = DiffOp{Kind: DiffInsert, Text: line}
		}
		return UnifiedPatchOps(path, ops, contextLines)
	}
	if len(newLines) == 0 {
		ops := make([]DiffOp, len(oldLines))
		for i, line := range oldLines {
			ops[i] = DiffOp{Kind: DiffDelete, Text: line}
		}
		return UnifiedPatchOps(path, ops, contextLines)
	}
	return UnifiedPatchOps(path, DiffLines(oldLines, newLines), contextLines)
}

// UnifiedPatchOps formats an already-computed sequence of line-level DiffOps
// into a standard unified diff (patch.v1) with bounded context windows.
func UnifiedPatchOps(path string, ops []DiffOp, contextLines int) (string, int, int) {
	if len(ops) == 0 {
		return "", 0, 0
	}
	if contextLines < 0 {
		contextLines = 0
	}
	if path == "" {
		path = "file"
	}

	// Track 1-based line numbers at each op index and locate changed ranges.
	oldNos := make([]int, len(ops))
	newNos := make([]int, len(ops))
	oldCur, newCur := 1, 1
	ins, del := 0, 0
	hasOld, hasNew := false, false
	type span struct{ start, end int }
	var ranges []span
	for i, op := range ops {
		oldNos[i] = oldCur
		newNos[i] = newCur
		switch op.Kind {
		case DiffEqual:
			hasOld, hasNew = true, true
			oldCur++
			newCur++
		case DiffDelete:
			hasOld = true
			del++
			oldCur++
		case DiffInsert:
			hasNew = true
			ins++
			newCur++
		}
		if op.Kind != DiffEqual {
			s := max(0, i-contextLines)
			e := min(len(ops), i+contextLines+1)
			if len(ranges) > 0 && s <= ranges[len(ranges)-1].end {
				ranges[len(ranges)-1].end = max(ranges[len(ranges)-1].end, e)
			} else {
				ranges = append(ranges, span{s, e})
			}
		}
	}
	if len(ranges) == 0 {
		return "", 0, 0
	}

	var b strings.Builder
	if !hasOld {
		fmt.Fprintf(&b, "--- /dev/null\n+++ %s\n", path)
	} else if !hasNew {
		fmt.Fprintf(&b, "--- %s\n+++ /dev/null\n", path)
	} else {
		fmt.Fprintf(&b, "--- %s\n+++ %s\n", path, path)
	}

	for _, r := range ranges {
		oldCount, newCount := 0, 0
		for i := r.start; i < r.end; i++ {
			switch ops[i].Kind {
			case DiffEqual:
				oldCount++
				newCount++
			case DiffDelete:
				oldCount++
			case DiffInsert:
				newCount++
			}
		}
		oldStart := oldNos[r.start]
		newStart := newNos[r.start]
		if oldCount == 0 {
			oldStart = max(0, oldStart-1)
		}
		if newCount == 0 {
			newStart = max(0, newStart-1)
		}
		fmt.Fprintf(&b, "@@ -%d,%d +%d,%d @@\n", oldStart, oldCount, newStart, newCount)
		for i := r.start; i < r.end; i++ {
			switch ops[i].Kind {
			case DiffEqual:
				b.WriteByte(' ')
			case DiffDelete:
				b.WriteByte('-')
			case DiffInsert:
				b.WriteByte('+')
			}
			b.WriteString(ops[i].Text)
			b.WriteByte('\n')
		}
	}
	return b.String(), ins, del
}
