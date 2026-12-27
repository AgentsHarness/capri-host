package acp

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	"github.com/AgentsHarness/capri-host/internal/timeline"
)

// btwHistoryRecord 是 btw_history.jsonl 的一行（BtwEntry，camelCase）。
type btwHistoryRecord struct {
	BtwSessionId string `json:"btwSessionId"`
	Question     string `json:"question"`
	Answer       string `json:"answer"`
	Model        string `json:"model"`
	Success      bool   `json:"success"`
	Error        string `json:"error"`
	AskedAt      string `json:"askedAt"`
}

// btwAnchorSeq 返回 askedMs 之前最近一条归一化信封的 msgSeq（排序键
// agentTimestampMs ≤ askedMs 的最大序号）；早于全部信封 → -1。view.order
// 按 (agentTsMs, 行号) 升序，直接二分。
func btwAnchorSeq(view *normalizedHistory, askedMs int64) int {
	return sort.Search(len(view.order), func(i int) bool {
		return view.lines[view.order[i]].agentTsMs > askedMs
	}) - 1
}

// btwWindowRecords 读出本地 btw 侧问记录并换算锚点，按分页窗口 [start, end)
// 切片（窗口互斥划分，锚点落在哪个窗口就由哪页携带；置顶锚点归最老已
// 加载页）。文件不存在/解析失败 → 无记录（不报错；agent 透传路径本就
// 无该文件）。
func btwWindowRecords(dir string, view *normalizedHistory, start, end int) []SessionBtw {
	data, err := readSessionFile(dir, "btw_history.jsonl")
	if err != nil {
		return nil
	}
	var out []SessionBtw
	for _, line := range bytes.Split(data, []byte("\n")) {
		line = bytes.TrimSpace(line)
		if len(line) == 0 {
			continue
		}
		var rec btwHistoryRecord
		if json.Unmarshal(line, &rec) != nil {
			continue
		}
		if rec.AskedAt == "" {
			continue
		}
		asked, err := time.Parse(time.RFC3339Nano, rec.AskedAt)
		if err != nil {
			continue
		}
		askedMs := asked.UnixMilli()
		anchor := btwAnchorSeq(view, askedMs)
		// 窗口归属：锚点落在 [start, end) 内；早于一切信封的记录只在
		// 最老已加载页（start=0）携带。窗口互斥 → 跨页加载恰出现一次。
		if !(anchor >= start && anchor < end) && !(anchor < 0 && start == 0) {
			continue
		}
		out = append(out, SessionBtw{
			BtwSessionId: rec.BtwSessionId,
			AskedAt:      askedMs,
			Question:     rec.Question,
			Answer:       rec.Answer,
			Err:          rec.Error,
			Success:      rec.Success,
			Model:        rec.Model,
			AfterMsgSeq:  anchor,
		})
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].AfterMsgSeq != out[j].AfterMsgSeq {
			return out[i].AfterMsgSeq < out[j].AfterMsgSeq
		}
		return out[i].AskedAt < out[j].AskedAt
	})
	return out
}

// safeSessionID 判断 sessionId 能否安全参与路径拼接（空、分隔符、
// `..` 一律拒绝，绝不允许穿越到 sessions 目录之外）。
func safeSessionID(sessionID string) bool {
	return sessionID != "" && sessionID != "." &&
		!strings.ContainsAny(sessionID, `/\`) &&
		!strings.Contains(sessionID, "..")
}

// resolveSessionUpdatesFile 解析会话 updates.jsonl 的实际位置，不依赖
// 调用方给的 cwd 一定属于该会话。先按 cwd 拼直接路径：存在（且不是
// 目录）就原样返回，不做任何扫描——这是绝大多数调用的热路径。子代理
// 会话的 cwd 与父会话不同时，FE 只能传父 cwd，直接路径落空，此时按
// sessionId 在 sessions/ 的一级子目录（cwd 编码目录）里查
// <sessionId>/updates.jsonl；畸形 sessionId 会让 Join 越界，先整体拒绝。
// 命中多份（session id 理论上唯一）取 mtime 最新的一份并记录所用路径。
func resolveSessionUpdatesFile(grokHome, cwd, sessionID string) (string, bool) {
	if grokHome == "" || !safeSessionID(sessionID) {
		return "", false
	}
	if path := sessionUpdatesFile(grokHome, cwd, sessionID); path != "" {
		// 这里只定位文件。打开时统一验证路径和文件身份。
		if st, err := os.Lstat(path); err == nil && !st.IsDir() {
			return path, true
		}
	}
	root := filepath.Join(grokHome, "sessions")
	entries, err := os.ReadDir(root)
	if err != nil {
		return "", false
	}
	best, bestMod, matches := "", time.Time{}, 0
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		candidate := filepath.Join(root, e.Name(), sessionID, "updates.jsonl")
		st, err := os.Lstat(candidate)
		if err != nil || st.IsDir() {
			continue
		}
		matches++
		if best == "" || st.ModTime().After(bestMod) {
			best, bestMod = candidate, st.ModTime()
		}
	}
	if best == "" {
		return "", false
	}
	log.Printf("[Capri-host] session updates resolved by session id (matches=%d, cwd=%q): %s", matches, cwd, best)
	return best, true
}

// An unsafe local timeline must not be reopened by the agent fallback.
func (b *Bridge) openHistoryUpdates(sessionID, cwd string) (*os.File, error) {
	if !safeSessionID(sessionID) || cwd == "." || cwd == ".." {
		return nil, protocol.ErrInvalid
	}
	path, found := resolveSessionUpdatesFile(b.grokHome(), cwd, sessionID)
	if !found {
		return nil, errLocalHistoryUnavailable
	}
	f, err := openSessionFile(filepath.Dir(path), path)
	if errors.Is(err, protocol.ErrInvalid) || errors.Is(err, protocol.ErrConflict) {
		return nil, fmt.Errorf("%w，无法核实原生会话文件 updates.jsonl", protocol.ErrConflict)
	}
	if err != nil {
		return nil, errLocalHistoryUnavailable
	}
	return f, nil
}

// localUpdatesPage 在本地归一化可用时从 msgSeq 空间分页服务。分页语义
// （契约）：turnIndex/offset/limit/promptStarts 一律在 msgSeq 空间解释——
// turnIndex:N = 归一化序列的最后 N 个 prompt 轮；offset/limit 切
// [offset, offset+limit) 窗口，负 offset 按 agent 的 wire 语义解释为尾部
// 起点（-N = 倒数第 N 条起）（turnIndex 与 offset/limit 同给时 turnIndex
// 优先）。msgSeq 空间即「回退死分支被截断后的存活序列」（见
// filterRewindBranch），totalCount / promptStarts 同处该空间。每条 update
// 顶层带 msgSeq；promptStarts 由 host 重算；totalCount = 存活条数。
// opts.Detail == meta 时只算窗口与锚点、不读信封（见 lite.go）。
func (b *Bridge) localUpdatesPage(sessionID, cwd string, opts SessionUpdatesOpts) (UpdatesPage, error) {
	f, err := b.openHistoryUpdates(sessionID, cwd)
	if err != nil {
		return UpdatesPage{}, err
	}
	defer f.Close()
	view, ok := b.normalizedHistoryFile(f)
	if !ok {
		return UpdatesPage{}, errLocalHistoryUnavailable
	}
	total := len(view.order)
	start, end := timeline.Window(total, view.promptStarts, opts)
	page := UpdatesPage{
		TotalCount:     total,
		HasMore:        end < total,
		PromptStarts:   view.promptStarts,
		PromptPreviews: view.promptPreviews,
		Btw:            btwWindowRecords(filepath.Dir(f.Name()), view, start, end),
	}
	if opts.Detail == DetailMeta {
		page.Projected = DetailMeta
		return page, nil
	}
	if err := view.readEnvelopesByRank(f, start, end, opts.Detail, &page); err != nil {
		return UpdatesPage{}, fmt.Errorf("%w: %v", errLocalHistoryRead, err)
	}
	if !view.unsafeBranchOrder && f.Name() == sessionUpdatesFile(b.grokHome(), cwd, sessionID) {
		turn := sort.SearchInts(view.promptStarts, start) - 1
		entryID := ""
		if turn >= 0 {
			entryID = view.branchEntryID(sessionID, cwd, turn)
		}
		for i, row := range page.Updates {
			if turn+1 < len(view.promptStarts) && view.promptStarts[turn+1] == start+i {
				turn++
				entryID = view.branchEntryID(sessionID, cwd, turn)
			}
			if entryID != "" {
				row.(map[string]any)["branchEntryId"] = entryID
			}
		}
	}
	if opts.Detail == DetailLite {
		timeline.FinishLitePage(&page)
	}
	stampGrokThoughtEnvelopes(page.Updates)
	return page, nil
}

// File order can differ from msgSeq order. Resolve IDs before trimming each
// row, then merge tools and thoughts only after the ordered window is complete.
func (view *normalizedHistory) readEnvelopesByRank(f *os.File, start, end int, detail string, page *UpdatesPage) error {
	page.Updates = make([]any, end-start)
	want := make(map[int]int, end-start)
	for seq := start; seq < end; seq++ {
		want[view.lines[view.order[seq]].line] = seq
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return err
	}
	sc := historyScanner(f)
	rank := 0
	for len(want) > 0 && sc.Scan() {
		line := sc.Bytes()
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		seq, needed := want[rank]
		rank++
		if !needed {
			continue
		}
		var obj map[string]any
		if json.Unmarshal(line, &obj) != nil || obj == nil {
			return fmt.Errorf("missing envelope at msgSeq %d", seq)
		}
		obj["msgSeq"] = seq
		delete(obj, "branchEntryId")
		if id := view.synthToolCallIDs[seq]; id != "" {
			injectSynthToolCallID(obj, id)
		}
		if detail == DetailLite {
			page.OmittedBytes += int64(timeline.ProjectLiteEnvelope(obj))
		} else {
			compactToolOutput(obj)
		}
		page.Updates[seq-start] = obj
		delete(want, rank-1)
	}
	if err := sc.Err(); err != nil {
		return err
	}
	for _, seq := range want {
		return fmt.Errorf("missing envelope at msgSeq %d", seq)
	}
	return nil
}

// Grok stores terminal output as JSON byte arrays. []byte would marshal as
// base64, whereas []uint16 preserves the numeric wire format. Leave arbitrary
// tool payloads untouched when they contain anything other than bytes.
func compactToolOutput(obj map[string]any) {
	params, _ := obj[kParams].(map[string]any)
	update, _ := params[kUpdate].(map[string]any)
	compactToolUpdate(update)
}

func compactToolUpdate(update map[string]any) {
	raw, _ := update["rawOutput"].(map[string]any)
	output, _ := raw["output"].([]any)
	if len(output) < 128 {
		return
	}
	values := make([]uint16, len(output))
	for i, value := range output {
		n, ok := value.(float64)
		if !ok || math.Signbit(n) || n > 255 || float64(uint16(n)) != n {
			return
		}
		values[i] = uint16(n)
	}
	raw["output"] = values
}

// LocalSessionDiffs aggregates completed file edits directly from Grok's
// local updates.jsonl (after applying rewind_marker truncation) without
// waking or spawning the Grok process.
func (b *Bridge) LocalSessionDiffs(sessionID, cwd string) []timeline.SessionDiffFile {
	if sessionID == "" || cwd == "" {
		return []timeline.SessionDiffFile{}
	}
	page, err := b.localUpdatesPage(sessionID, cwd, SessionUpdatesOpts{})
	if err != nil || len(page.Updates) == 0 {
		return []timeline.SessionDiffFile{}
	}
	cleanCwd := filepath.Clean(cwd)
	realCwd := resolveRealPath(cleanCwd)
	rows := make([]map[string]any, 0, len(page.Updates))
	for _, raw := range page.Updates {
		row, ok := raw.(map[string]any)
		if !ok || row == nil {
			continue
		}
		if params, ok := row[kParams].(map[string]any); ok {
			if up, ok := params[kUpdate].(map[string]any); ok {
				normalizeDiffContentBlocks(up["content"], cleanCwd, realCwd)
			}
		}
		rows = append(rows, row)
	}
	acc := timeline.NewSessionDiffAccumulator(cleanCwd)
	acc.CollectFromReplay(rows)
	return acc.Files()
}

func resolveRealPath(p string) string {
	clean := filepath.Clean(p)
	if resolved, err := filepath.EvalSymlinks(clean); err == nil {
		return filepath.Clean(resolved)
	}
	dir := clean
	var tail []string
	for {
		parent := filepath.Dir(dir)
		if parent == dir {
			return clean
		}
		tail = append(tail, filepath.Base(dir))
		dir = parent
		if resolved, err := filepath.EvalSymlinks(dir); err == nil {
			for i := len(tail) - 1; i >= 0; i-- {
				resolved = filepath.Join(resolved, tail[i])
			}
			return filepath.Clean(resolved)
		}
	}
}

func normalizeDiffContentBlocks(raw any, cleanCwd, realCwd string) {
	blocks, ok := raw.([]any)
	if !ok {
		return
	}
	for _, item := range blocks {
		m, ok := item.(map[string]any)
		if !ok || m["type"] != "diff" {
			continue
		}
		if p, ok := m["path"].(string); ok && p != "" && realCwd != "" && filepath.IsAbs(p) {
			clean := filepath.Clean(p)
			if rel, err := filepath.Rel(cleanCwd, clean); err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
				realP := resolveRealPath(clean)
				if rel, err := filepath.Rel(realCwd, realP); err == nil && rel != "." && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
					m["path"] = filepath.Join(cleanCwd, rel)
				}
			}
		}
		// Coalesce JSON null oldText/newText when the sibling side is a string
		// so SessionDiffAccumulator.CollectFromReplay accepts pure adds/deletes.
		_, oldStr := m["oldText"].(string)
		_, newStr := m["newText"].(string)
		if !oldStr && m["oldText"] == nil && newStr {
			m["oldText"] = ""
		} else if !newStr && m["newText"] == nil && oldStr {
			m["newText"] = ""
		}
	}
}
