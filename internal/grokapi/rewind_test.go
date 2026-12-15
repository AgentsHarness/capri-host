package grokapi

import "testing"

func TestNormalizeRewindPoints(t *testing.T) {
	cases := []struct {
		name string
		res  map[string]any
		want []map[string]any
	}{
		{
			name: "flat camelCase",
			res:  map[string]any{"points": []any{map[string]any{"index": float64(0), "timestamp": float64(100), "summary": "s"}}},
			want: []map[string]any{{"index": int64(0), "timestamp": float64(100), "summary": "s"}},
		},
		{
			name: "wrapped snake_case",
			res: map[string]any{"result": map[string]any{"points": []any{
				map[string]any{"prompt_index": float64(1), "ts": float64(200)},
			}}},
			want: []map[string]any{{"index": int64(1), "timestamp": float64(200)}},
		},
		{
			name: "rewindPoints key and target_prompt_index",
			res:  map[string]any{"rewindPoints": []any{map[string]any{"target_prompt_index": float64(3), "timestamp": float64(300)}}},
			want: []map[string]any{{"index": int64(3), "timestamp": float64(300)}},
		},
		{
			// The real grok agent serializes RewindPointsResponse verbatim:
			// a top-level snake_case `rewind_points` key with
			// prompt_index / created_at / prompt_preview fields.
			name: "agent raw snake_case rewind_points",
			res: map[string]any{"rewind_points": []any{
				map[string]any{
					"prompt_index":       float64(2),
					"created_at":         "2026-08-07T14:00:26Z",
					"num_file_snapshots": float64(1),
					"has_file_changes":   true,
					"prompt_preview":     "删除history上方的按钮们",
				},
			}},
			want: []map[string]any{{
				"index":          int64(2),
				"timestamp":      "2026-08-07T14:00:26Z",
				"summary":        "删除history上方的按钮们",
				"hasFileChanges": true,
			}},
		},
		{
			name: "points without index dropped",
			res:  map[string]any{"points": []any{map[string]any{"timestamp": float64(1)}, "not-a-map"}},
			want: nil,
		},
		{
			name: "nil input",
			res:  nil,
			want: nil,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := NormalizeRewindPoints(c.res)
			if len(got) != len(c.want) {
				t.Fatalf("got %d points, want %d: %+v", len(got), len(c.want), got)
			}
			for i := range got {
				for k, wantV := range c.want[i] {
					if got[i][k] != wantV {
						t.Errorf("point[%d].%s = %v, want %v (point=%+v)", i, k, got[i][k], wantV, got[i])
					}
				}
			}
		})
	}
}
