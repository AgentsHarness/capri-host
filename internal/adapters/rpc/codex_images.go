package rpc

import (
	"context"
	"os"
	"path/filepath"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

// Local transcripts can be newer than the archive by a few milliseconds.
// Older Hosts skipped imageGeneration entirely. Use the output directory
// only as a cheap hint. The owning thread supplies the actual references.
func (driver *Driver) SupplementHistory(ctx context.Context, source protocol.HistorySource, local []object) []object {
	if driver.Kind != "codex" || source.NativeID == "" || !filepath.IsLocal(source.NativeID) {
		return local
	}
	home, err := driver.archiveHome()
	if err != nil {
		return local
	}
	files, err := os.ReadDir(filepath.Join(home, "generated_images", source.NativeID))
	if err != nil || len(files) == 0 {
		return local
	}
	// Current Hosts already recorded these references in the local stream.
	// Avoid decoding the native transcript on every page in that case.
	missing := make(map[string]bool)
	for _, file := range files {
		if file.Type().IsRegular() {
			missing[strings.TrimSuffix(file.Name(), filepath.Ext(file.Name()))] = true
		}
	}
	for _, row := range local {
		update := stdio.Map(stdio.Map(row["params"])["update"])
		if ref := stdio.Map(update["generatedImage"]); ref != nil {
			delete(missing, stdio.Text(ref["itemId"]))
		}
	}
	if len(missing) > 0 {
		if native, err := driver.Replay(ctx, source); err == nil {
			return mergeGeneratedImages(local, native)
		}
	}
	return local
}

func mergeGeneratedImages(local, native []object) []object {
	seen := make(map[string]object)
	for _, row := range local {
		update := stdio.Map(stdio.Map(row["params"])["update"])
		if id := stdio.Text(update["toolCallId"]); id != "" && update["status"] == "completed" {
			seen[id] = update
		}
	}
	var merged []object
	next := 0
	for _, row := range native {
		params := stdio.Map(row["params"])
		update := stdio.Map(params["update"])
		if update["generatedImage"] == nil {
			continue
		}
		id := stdio.Text(update["toolCallId"])
		if existing := seen[id]; existing != nil {
			existing["generatedImage"] = update["generatedImage"]
			continue
		}
		// Native and local prompt IDs differ. Match by the completion time
		// inside a local turn and keep its metadata for paging and replay.
		stamp := number(row["timestamp"])
		for next < len(local) && number(local[next]["timestamp"]) < stamp {
			merged = append(merged, local[next])
			next++
		}
		if next == 0 || next == len(local) {
			continue
		}
		before := stdio.Map(stdio.Map(local[next-1]["params"])["_meta"])
		after := stdio.Map(stdio.Map(local[next]["params"])["_meta"])
		if prompt := stdio.Text(before["promptId"]); prompt == "" || prompt != after["promptId"] {
			continue
		}
		meta := fields(before, "promptId", "turnStartMs", "streamStartMs")
		meta["agentTimestampMs"] = row["timestamp"]
		params["_meta"] = meta
		update["sessionUpdate"] = "tool_call"
		merged = append(merged, row)
		seen[id] = update
	}
	if next == 0 {
		return local
	}
	return append(merged, local[next:]...)
}
