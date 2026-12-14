package grokapi

import "encoding/json"

func PromptIndex(value any) (int64, bool) {
	var index int64
	switch v := value.(type) {
	case float64:
		index = int64(v)
		if float64(index) != v {
			return 0, false
		}
	case json.Number:
		var err error
		index, err = v.Int64()
		if err != nil {
			return 0, false
		}
	case int64:
		index = v
	case int:
		index = int64(v)
	default:
		return 0, false
	}
	return index, index >= 0 && int64(int(index)) == index
}

// Preserve the legacy shape, including optional fields. An invalid or ambiguous
// index must never shift the following points onto another turn.
func NormalizeRewindPoints(res map[string]any) []map[string]any {
	if inner, ok := res["result"].(map[string]any); ok {
		res = inner
	}
	raw, _ := field(res, "points", "rewindPoints", "rewind_points").([]any)
	out := make([]map[string]any, 0, len(raw))
	for _, v := range raw {
		row, _ := v.(map[string]any)
		idx, ok := PromptIndex(field(row, "index", "promptIndex", "prompt_index", "target_prompt_index", "targetPromptIndex", "targetIndex"))
		if !ok {
			continue
		}
		pt := map[string]any{"index": idx}
		if ts := field(row, "timestamp", "ts", "created_at", "createdAt"); ts != nil {
			pt["timestamp"] = ts
		}
		if summary, ok := field(row, "summary", "description", "prompt_preview", "promptPreview").(string); ok {
			pt["summary"] = summary
		}
		if files, ok := field(row, "has_file_changes", "hasFileChanges").(bool); ok {
			pt["hasFileChanges"] = files
		}
		out = append(out, pt)
	}
	return out
}

func field(row map[string]any, keys ...string) any {
	for _, key := range keys {
		if val, ok := row[key]; ok {
			return val
		}
	}
	return nil
}
