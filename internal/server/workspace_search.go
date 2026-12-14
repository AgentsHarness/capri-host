package server

import (
	"bytes"
	"context"
	"io"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"unicode"
	"unicode/utf16"

	"github.com/AgentsHarness/capri-host/internal/protocol"
)

const workspaceSearchBudget = 50000

type workspaceMatch struct {
	Path    string `json:"path"`
	Indices []int  `json:"matchedIndices"`
	Score   int    `json:"score"`
}

type workspaceMatches struct {
	Matches   []workspaceMatch `json:"matches"`
	Total     int              `json:"total"`
	Truncated bool             `json:"truncated,omitempty"`
}

func searchWorkspace(ctx context.Context, root *os.Root, body workspaceRequest) (any, error) {
	res := workspaceMatches{Matches: []workspaceMatch{}}
	query := strings.TrimPrefix(strings.TrimSpace(body.Query), "./")
	if query == "" {
		return res, nil
	}
	if len(query) > 256 {
		return nil, protocol.ErrInvalid
	}
	needle := []rune(strings.ToLower(query))
	limit := body.Limit
	if limit <= 0 {
		limit = 20
	}
	limit = min(limit, 50)
	budget := workspaceSearchBudget
	visit := func(name string) {
		if !workspacePath(name) {
			return
		}
		match := matchWorkspaceFile(name, needle)
		if match.Indices == nil {
			return
		}
		res.Total++
		pos, found := slices.BinarySearchFunc(res.Matches, match, func(a, b workspaceMatch) int {
			if a.Score == b.Score {
				return strings.Compare(a.Path, b.Path)
			}
			return b.Score - a.Score
		})
		if found || pos >= limit {
			return
		}
		// The index may include deleted files, symlinks and submodules.
		info, err := root.Lstat(filepath.FromSlash(name))
		if err != nil || !info.Mode().IsRegular() || !validGitFile(root, name) {
			res.Total--
			return
		}
		res.Matches = slices.Insert(res.Matches, pos, match)
		if len(res.Matches) > limit {
			res.Matches = res.Matches[:limit]
		}
	}
	res.Truncated = visitWorkspace(ctx, root, visit, &budget)
	return res, nil
}

func visitWorkspace(ctx context.Context, root *os.Root, visit func(string), budget *int) bool {
	out, truncated, err := workspaceGit(ctx, root.Name(), 4<<20, "ls-files", "-z", "--cached", "--others", "--exclude-standard", "--deduplicate", "--", ".")
	if err == nil {
		for name := range strings.SplitSeq(string(out[:bytes.LastIndexByte(out, 0)+1]), "\x00") {
			if *budget == 0 || ctx.Err() != nil {
				break
			}
			*budget--
			visit(name)
		}
	} else if ctx.Err() == nil {
		walkWorkspace(ctx, root, ".", nil, budget, visit)
	}
	return truncated || *budget == 0 || ctx.Err() != nil
}

// Prefer file names over parent directories, then contiguous runs and short paths.
func matchWorkspaceFile(name string, needle []rune) workspaceMatch {
	base := strings.LastIndexByte(name, '/') + 1
	for _, start := range []int{base, 0} {
		var indices []int
		pos, matched := 0, 0
		score := -len(name)
		if start == base {
			score += 1000
		}
		for i, r := range name[start:] {
			width := utf16.RuneLen(r)
			if unicode.ToLower(r) == needle[matched] {
				if i == 0 {
					score += 100
				} else if len(indices) > 0 && indices[len(indices)-1] == pos-1 {
					score += 10
				}
				indices = append(indices, pos)
				if width == 2 {
					indices = append(indices, pos+1)
				}
				matched++
				if matched == len(needle) {
					offset := 0
					for _, c := range name[:start] {
						offset += utf16.RuneLen(c)
					}
					for j := range indices {
						indices[j] += offset
					}
					return workspaceMatch{Path: name, Indices: indices, Score: score}
				}
			}
			pos += width
		}
		if base == 0 {
			break
		}
	}
	return workspaceMatch{}
}

// Without a repo (or a Git executable) walk a bounded tree without following links.
func walkWorkspace(ctx context.Context, root *os.Root, dir string, rules []workspaceIgnore, budget *int, visit func(string)) {
	if ctx.Err() != nil || *budget == 0 || strings.Count(dir, "/") >= 32 {
		return
	}
	d, err := root.Open(filepath.FromSlash(dir))
	if err != nil {
		return
	}
	defer d.Close()
	rules = workspaceIgnores(root, dir, rules)
	for {
		entries, err := d.ReadDir(128)
		for _, entry := range entries {
			if *budget == 0 || ctx.Err() != nil {
				return
			}
			*budget--
			name := path.Join(dir, entry.Name())
			if !workspacePath(name) || entry.Type()&os.ModeSymlink != 0 {
				continue
			}
			if entry.IsDir() {
				switch entry.Name() {
				case "node_modules", ".venv", ".cache", "__pycache__", ".hg", ".svn":
					continue
				}
			}
			ignored := false
			for _, rule := range rules {
				if rule.dir && !entry.IsDir() {
					continue
				}
				target := entry.Name()
				if rule.relative {
					target = strings.TrimPrefix(name, rule.prefix)
				}
				if rule.matches(target) {
					ignored = !rule.negate
				}
			}
			if ignored {
				continue
			}
			if entry.IsDir() {
				walkWorkspace(ctx, root, name, rules, budget, visit)
			} else if entry.Type().IsRegular() {
				visit(name)
			}
		}
		if err != nil {
			return
		}
	}
}

type workspaceIgnore struct {
	prefix, pattern       string
	relative, dir, negate bool
}

// path.Match does not let ** span directory boundaries. Advance one path
// component at a time, retaining the most recent ** as a retry point.
func (rule workspaceIgnore) matches(name string) bool {
	if !strings.Contains(rule.pattern, "**") {
		ok, _ := path.Match(rule.pattern, name)
		return ok
	}
	parts, patterns := strings.Split(name, "/"), strings.Split(rule.pattern, "/")
	i, j, star, retry := 0, 0, -1, 0
	for i < len(parts) {
		if j < len(patterns) {
			if patterns[j] == "**" {
				star, retry = j, i
				j++
				continue
			}
			if ok, _ := path.Match(patterns[j], parts[i]); ok {
				i++
				j++
				continue
			}
		}
		if star < 0 {
			return false
		}
		retry++
		i, j = retry, star+1
	}
	return j == len(patterns)
}

func workspaceIgnores(root *os.Root, dir string, rules []workspaceIgnore) []workspaceIgnore {
	name := filepath.Join(dir, ".gitignore")
	if info, err := root.Lstat(name); err != nil || !info.Mode().IsRegular() {
		return rules
	}
	f, err := root.Open(name)
	if err != nil {
		return rules
	}
	defer f.Close()
	data, _ := io.ReadAll(io.LimitReader(f, 64<<10))
	for line := range strings.SplitSeq(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		pattern, negate := strings.CutPrefix(line, "!")
		pattern, onlyDir := strings.CutSuffix(pattern, "/")
		rules = append(rules, workspaceIgnore{
			prefix: dir + "/", pattern: strings.TrimPrefix(pattern, "/"),
			relative: strings.Contains(pattern, "/"), dir: onlyDir, negate: negate,
		})
	}
	return rules
}
