package acp

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
)

// ── 归一化视图缓存 ──────────────────────────────────────────────────────

// historyCacheEntry 按文件身份、大小和修改时间失效。只存行级元数据，
// 不缓存信封内容（信封每次按窗口从文件现读）。
type historyCacheEntry struct {
	file os.FileInfo
	view *normalizedHistory
}

// A restored or atomically replaced history can retain both size and mtime.
func sameHistoryFile(a, b os.FileInfo) bool {
	return a.Size() == b.Size() && a.ModTime().Equal(b.ModTime()) && os.SameFile(a, b)
}

// historyCache 缓存会话 updates.jsonl 的归一化视图。Bridge 持有一个
// 实例，缓存锁纪律收敛在本类型内。
type historyCache struct {
	mu      sync.Mutex
	entries map[string]*historyCacheEntry
}

func (hc *historyCache) get(path string, file os.FileInfo) (*normalizedHistory, bool) {
	hc.mu.Lock()
	defer hc.mu.Unlock()
	if ent, ok := hc.entries[path]; ok && sameHistoryFile(ent.file, file) {
		return ent.view, true
	}
	return nil, false
}

func (hc *historyCache) put(path string, file os.FileInfo, view *normalizedHistory) {
	hc.mu.Lock()
	defer hc.mu.Unlock()
	if hc.entries == nil {
		hc.entries = make(map[string]*historyCacheEntry)
	}
	hc.entries[path] = &historyCacheEntry{file: file, view: view}
}

// 直播恢复工具调用时只需要视图，分页还要在同一文件上读取信封。
func (b *Bridge) normalizedSessionHistory(path string) (*normalizedHistory, bool) {
	f, err := openSessionFile(filepath.Dir(path), path)
	if err != nil {
		return nil, false
	}
	defer f.Close()
	return b.normalizedHistoryFile(f)
}

func (b *Bridge) normalizedHistoryFile(f *os.File) (*normalizedHistory, bool) {
	st, err := f.Stat()
	if err != nil {
		return nil, false
	}
	if view, ok := b.hist.get(f.Name(), st); ok {
		return view, true
	}
	meta, err := scanUpdateLineMeta(f, false, parseUpdateLineMeta)
	if err != nil {
		return nil, false
	}
	view, err := normalizeHistory(f.Name(), meta)
	if err != nil {
		return nil, false
	}
	b.hist.put(f.Name(), st, view)
	return view, true
}

// ── 本地分页服务（msgSeq 空间）─────────────────────────────────────────

// errLocalHistoryUnavailable：本地归一化不可用（无文件 / 无时间戳），
// 调用方走 agent RPC 透传。errLocalHistoryRead：已经在 msgSeq 空间里，
// 窗口读失败——返回错误，不得透传换空间。
var (
	errLocalHistoryUnavailable = errors.New("local session history unavailable")
	errLocalHistoryRead        = errors.New("local session history window read failed")
)
