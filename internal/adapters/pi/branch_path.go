package pi

import (
	"bufio"
	"crypto/sha256"
	"encoding/json"
	"os"
	"slices"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

type branchNode struct {
	parent  string
	user    bool
	history bool
	digest  [32]byte
}
type branchPath struct {
	entries map[string]branchNode
	leaf    string
	legacy  bool
}

// Pi may append settings when opening a private copy. Freeze the actual
// source leaf and reject orphaned or regenerated IDs before starting RPC.
func readBranchPath(file string, source protocol.HistorySource, parent string) (branchPath, error) {
	path := branchPath{entries: map[string]branchNode{}}
	f, err := os.Open(file)
	if err != nil {
		return path, err
	}
	defer f.Close()
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 65536), 64<<20)
	var header object
	if !scanner.Scan() || json.Unmarshal(scanner.Bytes(), &header) != nil || header["type"] != "session" ||
		header["id"] != source.NativeID || !sameWorkspace(header["cwd"], source.Cwd) ||
		sessionID(stdio.Text(header["cwd"]), source.NativeID) != source.ID || parent != "" && header["parentSession"] != parent {
		return path, protocol.ErrConflict
	}
	path.legacy = header["version"] == nil || header["version"] == float64(1)
	for scanner.Scan() {
		var entry object
		if json.Unmarshal(scanner.Bytes(), &entry) != nil {
			return path, protocol.ErrConflict
		}
		// v1 has a linear history. Pi assigns fresh random IDs on each
		// migration, so they cannot be offered as persistent locators.
		if path.legacy && parent == "" {
			continue
		}
		id := stdio.Text(entry["id"])
		if _, exists := path.entries[id]; id == "" || exists {
			return path, protocol.ErrConflict
		}
		prev := stdio.Text(entry["parentId"])
		if _, ok := path.entries[prev]; entry["parentId"] != nil && !ok {
			return path, protocol.ErrConflict
		}
		message := stdio.Map(entry["message"])
		if header["version"] == float64(2) && message["role"] == "hookMessage" {
			message["role"] = "custom"
		}
		node := branchNode{parent: prev, user: entry["type"] == "message" && message["role"] == "user"}
		// Labels are recreated and settings can be added by the native runtime.
		if entry["type"] == "message" || entry["type"] == "compaction" || entry["type"] == "branch_summary" {
			node.history = true
			data, _ := json.Marshal([]any{id, entry["type"], message, entry["summary"], entry["firstKeptEntryId"]})
			node.digest = sha256.Sum256(data)
		}
		path.entries[id] = node
		path.leaf = id
	}
	return path, scanner.Err()
}

func (path branchPath) history(leaf string) [][32]byte {
	var chain [][32]byte
	for leaf != "" {
		entry := path.entries[leaf]
		if entry.history {
			chain = append(chain, entry.digest)
		}
		leaf = entry.parent
	}
	return chain
}

func (path branchPath) project(result object, action string) {
	if action == "list" {
		result["messages"] = slices.DeleteFunc(stdio.List(result["messages"]), func(raw any) bool {
			row := stdio.Map(raw)
			return !path.entries[stdio.Text(row["entryId"])].user || stdio.Text(row["text"]) == ""
		})
		return
	}
	result["leafId"] = path.leaf
	pending := []object{result}
	for len(pending) > 0 {
		parent := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		key := "children"
		if parent["tree"] != nil {
			key = "tree"
		}
		parent[key] = slices.DeleteFunc(stdio.List(parent[key]), func(raw any) bool {
			node := stdio.Map(raw)
			id := stdio.Text(stdio.Map(node["entry"])["id"])
			if _, found := path.entries[id]; !found {
				return true
			}
			node["forkable"] = path.entries[id].user
			pending = append(pending, node)
			return false
		})
	}
}
