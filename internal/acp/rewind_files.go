package acp

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// Only fingerprints leave the snapshot reader. A missing file and an empty
// file are different outcomes, including when the native delete fails silently.
type rewindPlan struct {
	root   *os.Root
	before map[string]string
	after  map[string]string
}

type rewindSnapshot struct {
	Path    string          `json:"path"`
	Content json.RawMessage `json:"content"`
}

func (snapshot rewindSnapshot) digest(name string) (string, error) {
	var content *string
	if name == "" || snapshot.Path != "" && snapshot.Path != name || json.Unmarshal(snapshot.Content, &content) != nil {
		return "", protocol.ErrConflict
	}
	if content == nil {
		return "missing", nil
	}
	return fmt.Sprintf("%x", sha256.Sum256([]byte(*content))), nil
}

func (b *Bridge) readRewindPlan(source protocol.HistorySource, target int) (*rewindPlan, error) {
	if !filepath.IsAbs(source.Cwd) || !safeSessionID(source.ID) || source.ID == "." || target < 0 {
		return nil, protocol.ErrInvalid
	}
	path := filepath.Join(filepath.Dir(sessionUpdatesFile(b.grokHome(), source.Cwd, source.ID)), "rewind_points.jsonl")
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() {
		return nil, protocol.ErrConflict
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("%w，无法核对原生文件快照", protocol.ErrConflict)
	}
	defer file.Close()
	decoder := json.NewDecoder(file)
	before := map[string]string{}
	after := map[string]string{}
	last := -1
	for {
		var row struct {
			Index *int                      `json:"prompt_index"`
			Files map[string]rewindSnapshot `json:"file_snapshots"`
			After map[string]rewindSnapshot `json:"after_snapshots"`
		}
		err := decoder.Decode(&row)
		if err == io.EOF {
			break
		}
		if err != nil || row.Index == nil || *row.Index <= last {
			return nil, protocol.ErrConflict
		}
		last = *row.Index
		if last < target {
			continue
		}
		for name, snapshot := range row.Files {
			if _, ok := before[name]; ok {
				continue
			}
			before[name], err = snapshot.digest(name)
			if err != nil {
				return nil, err
			}
		}
		for name, snapshot := range row.After {
			after[name], err = snapshot.digest(name)
			if err != nil {
				return nil, err
			}
		}
	}
	if len(before) == 0 {
		return nil, protocol.ErrConflict
	}
	root, err := os.OpenRoot(source.Cwd)
	if err != nil {
		return nil, err
	}
	plan := &rewindPlan{root: root, before: before, after: after}
	paths := make(map[string]bool, len(before))
	for name := range before {
		rel, err := plan.localPath(name)
		if err != nil || paths[rel] {
			root.Close()
			return nil, fmt.Errorf("%w，无法安全访问快照路径 %q", protocol.ErrConflict, name)
		}
		if file, _, err := plan.openFile(rel); err == nil {
			file.Close()
		} else if !errors.Is(err, os.ErrNotExist) {
			root.Close()
			return nil, protocol.ErrConflict
		}
		paths[rel] = true
	}
	for name := range paths {
		for dir := filepath.Dir(name); dir != "."; dir = filepath.Dir(dir) {
			if paths[dir] {
				root.Close()
				return nil, protocol.ErrConflict
			}
		}
	}
	return plan, nil
}

func (plan *rewindPlan) localPath(path string) (string, error) {
	if path == "" || filepath.Clean(path) != path {
		return "", protocol.ErrInvalid
	}
	if filepath.IsAbs(path) {
		rel, err := filepath.Rel(plan.root.Name(), path)
		if err != nil {
			return "", err
		}
		path = rel
	}
	if !filepath.IsLocal(path) || path == "." {
		return "", protocol.ErrInvalid
	}
	current := ""
	for _, part := range strings.Split(filepath.ToSlash(path), "/") {
		if strings.EqualFold(part, ".git") {
			return "", protocol.ErrInvalid
		}
		current = filepath.Join(current, part)
		info, err := plan.root.Lstat(current)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil || info.Mode()&os.ModeSymlink != 0 || current == path && !info.Mode().IsRegular() || current != path && !info.IsDir() {
			return "", protocol.ErrConflict
		}
	}
	return path, nil
}

func (plan *rewindPlan) openFile(path string) (*os.File, string, error) {
	file, err := plan.root.Open(path)
	if err != nil {
		return nil, "", err
	}
	id, links, err := rewindIdentity(file)
	if err != nil || links != 1 {
		file.Close()
		return nil, "", protocol.ErrConflict
	}
	return file, id, nil
}

// Bind confirmation to the same file as well as its bytes. Native restores
// can replace the file themselves, so verify only the digest afterwards.
type rewindFileState struct {
	ID     string
	Digest string
}

func (plan *rewindPlan) fileState(name string) (rewindFileState, error) {
	path, err := plan.localPath(name)
	if err != nil {
		return rewindFileState{}, err
	}
	file, id, err := plan.openFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return rewindFileState{Digest: "missing"}, nil
	}
	if err != nil {
		return rewindFileState{}, err
	}
	defer file.Close()
	h := sha256.New()
	if _, err := io.Copy(h, file); err != nil {
		return rewindFileState{}, err
	}
	opened, openErr := file.Stat()
	live, liveErr := plan.root.Lstat(path)
	if openErr != nil || liveErr != nil || !live.Mode().IsRegular() || !os.SameFile(opened, live) {
		return rewindFileState{}, protocol.ErrConflict
	}
	return rewindFileState{ID: id, Digest: hex.EncodeToString(h.Sum(nil))}, nil
}

func rewindPaths(value any) ([]string, bool) {
	items, ok := value.([]any)
	if !ok {
		return nil, false
	}
	paths := make([]string, len(items))
	for i, item := range items {
		paths[i], _ = item.(string)
		if paths[i] == "" {
			return nil, false
		}
	}
	slices.Sort(paths)
	return paths, len(slices.Compact(slices.Clone(paths))) == len(paths)
}

func (plan *rewindPlan) preview(raw map[string]any, entryID string, out *capri.RewindResult) error {
	maps := []map[string]any{raw}
	reverted, ok := rewindPaths(pick(maps, "reverted_files", "revertedFiles"))
	if !ok || len(reverted) != 0 {
		return protocol.ErrConflict
	}
	clean, ok := rewindPaths(pick(maps, "clean_files", "cleanFiles"))
	if !ok {
		return protocol.ErrConflict
	}
	conflicts, ok := raw["conflicts"].([]any)
	if !ok || len(conflicts) == 0 && raw["error"] != nil && raw["error"] != "" {
		return protocol.ErrConflict
	}
	paths := slices.Clone(clean)
	for _, v := range conflicts {
		row, _ := v.(map[string]any)
		name, _ := row["path"].(string)
		kind, _ := pick([]map[string]any{row}, "conflict_type", "conflictType").(string)
		if name == "" || kind == "" {
			return protocol.ErrConflict
		}
		out.Conflicts = append(out.Conflicts, capri.RewindConflict{Path: name, ConflictType: kind})
		paths = append(paths, name)
	}
	current := map[string]rewindFileState{}
	for _, path := range paths {
		if _, found := plan.before[path]; !found {
			return protocol.ErrConflict
		}
		state, err := plan.fileState(path)
		if err != nil {
			return protocol.ErrConflict
		}
		current[path] = state
	}
	if len(current) != len(plan.before) || len(current) != len(paths) {
		return protocol.ErrConflict
	}
	// Native text reads can treat a newly created binary file like a missing
	// file. Never classify a path as clean on that evidence alone.
	for _, path := range clean {
		if current[path].Digest != plan.after[path] {
			out.Conflicts = append(out.Conflicts, capri.RewindConflict{Path: path, ConflictType: "unverified"})
		} else {
			out.CleanFiles = append(out.CleanFiles, path)
		}
	}
	slices.SortFunc(out.Conflicts, func(a, b capri.RewindConflict) int { return strings.Compare(a.Path, b.Path) })
	dir, err := plan.root.Open(".")
	if err != nil {
		return protocol.ErrConflict
	}
	defer dir.Close()
	identity, _, err := rewindIdentity(dir)
	opened, openErr := dir.Stat()
	live, liveErr := os.Stat(plan.root.Name())
	if err != nil || openErr != nil || liveErr != nil || !os.SameFile(opened, live) {
		return protocol.ErrConflict
	}
	out.PreviewID = historyDigest(entryID, out.Mode, out.CleanFiles, out.Conflicts, identity, current, plan.before, plan.after)
	return nil
}

func (plan *rewindPlan) verified(reverted []string) []string {
	var verified []string
	for _, name := range reverted {
		if want, ok := plan.before[name]; ok {
			if actual, err := plan.fileState(name); err == nil && actual.Digest == want {
				verified = append(verified, name)
			}
		}
	}
	return verified
}
