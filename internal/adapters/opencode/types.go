package opencode

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"math"
	"path/filepath"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func isSafeIDToken(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '-') {
			return false
		}
	}
	return true
}

func opencodeSessionID(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	if strings.HasPrefix(raw, "ses") && isSafeIDToken(raw) {
		return raw
	}
	sum := sha256.Sum256([]byte(raw))
	return "ses_" + hex.EncodeToString(sum[:16])
}

func opencodeMessageID(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	if strings.HasPrefix(raw, "msg_") && isSafeIDToken(raw) {
		return raw
	}
	sum := sha256.Sum256([]byte(raw))
	return "msg_" + hex.EncodeToString(sum[:16])
}

type object = map[string]any

type ocLocation struct {
	Directory string `json:"directory"`
}

type ocModelRef struct {
	ID         string `json:"id"`
	ProviderID string `json:"providerID"`
	Variant    string `json:"variant,omitempty"`
}

func (m ocModelRef) fullID() string {
	if m.ProviderID == "" || m.ID == "" {
		return ""
	}
	return m.ProviderID + "/" + m.ID
}

func parseModelID(full string) (providerID, id string, ok bool) {
	providerID, id, ok = strings.Cut(strings.TrimSpace(full), "/")
	if !ok || providerID == "" || id == "" {
		return "", "", false
	}
	return providerID, id, true
}

type ocCacheTokens struct {
	Read  int64 `json:"read"`
	Write int64 `json:"write"`
}

type ocTokens struct {
	Input     int64         `json:"input"`
	Output    int64         `json:"output"`
	Reasoning int64         `json:"reasoning"`
	Cache     ocCacheTokens `json:"cache"`
}

func (t ocTokens) zero() bool {
	return t.Input == 0 && t.Output == 0 && t.Reasoning == 0 && t.Cache.Read == 0 && t.Cache.Write == 0
}

// OpenCode V2 reports uncached input separately from cache read/write, and
// non-reasoning output separately from reasoning tokens. Capri expects
// InputTokens to include cache reads/writes, OutputTokens to include reasoning,
// and TotalTokens = InputTokens + OutputTokens.
func (t ocTokens) toCapri(calls, turns int64) capri.Tokens {
	input := t.Input + t.Cache.Read + t.Cache.Write
	output := t.Output + t.Reasoning
	out := capri.Tokens{
		InputTokens:         input,
		OutputTokens:        output,
		TotalTokens:         input + output,
		CachedReadTokens:    t.Cache.Read,
		CacheCreationTokens: t.Cache.Write,
		ReasoningTokens:     t.Reasoning,
		ModelCalls:          calls,
		Turns:               turns,
	}
	if input > 0 {
		out.CacheHitRate = min(1, float64(t.Cache.Read)/float64(input))
	}
	return out
}

func costToTicks(cost *float64) *int64 {
	if cost == nil || math.IsNaN(*cost) || math.IsInf(*cost, 0) {
		return nil
	}
	ticks := int64(math.Round(*cost * 1e10))
	return &ticks
}

func (t ocTokens) toDelta(cost *float64, apiDurationMs int64) *protocol.UsageDelta {
	return &protocol.UsageDelta{
		Tokens:        t.toCapri(1, 0),
		APIDurationMs: max(0, apiDurationMs),
		CostUSDTicks:  costToTicks(cost),
	}
}

type ocSessionTime struct {
	Created  int64 `json:"created"`
	Updated  int64 `json:"updated"`
	Busy     int64 `json:"busy,omitempty"`
	Idle     int64 `json:"idle,omitempty"`
	Viewed   int64 `json:"viewed,omitempty"`
	Archived int64 `json:"archived,omitempty"`
}

type ocPermissionRule struct {
	Action   string `json:"action"`
	Resource string `json:"resource"`
	Effect   string `json:"effect"`
}

type ocFileDiff struct {
	File      string `json:"file"`
	Path      string `json:"path"`
	OldPath   string `json:"oldPath"`
	NewPath   string `json:"newPath"`
	Status    string `json:"status,omitempty"`
	Additions int    `json:"additions"`
	Deletions int    `json:"deletions"`
	Patch     string `json:"patch"`
	Diff      string `json:"diff"`
}

type ocSavedPermission struct {
	ID        string `json:"id"`
	ProjectID string `json:"projectID"`
	Action    string `json:"action"`
	Resource  string `json:"resource"`
	Time      struct {
		Created int64 `json:"created"`
		Updated int64 `json:"updated"`
	} `json:"time"`
}

func (d ocFileDiff) name() string {
	for _, s := range []string{d.File, d.Path, d.NewPath, d.OldPath} {
		if strings.TrimSpace(s) != "" {
			return s
		}
	}
	return ""
}

type ocRevert struct {
	MessageID string       `json:"messageID"`
	PartID    string       `json:"partID,omitempty"`
	Snapshot  string       `json:"snapshot,omitempty"`
	Files     []ocFileDiff `json:"files,omitempty"`
}

type ocSessionInfo struct {
	Status      string             `json:"status,omitempty"`
	ID          string             `json:"id"`
	ParentID    string             `json:"parentID,omitempty"`
	ProjectID   string             `json:"projectID,omitempty"`
	Agent       string             `json:"agent,omitempty"`
	Model       *ocModelRef        `json:"model,omitempty"`
	Cost        float64            `json:"cost"`
	Tokens      ocTokens           `json:"tokens"`
	Outcome     string             `json:"outcome,omitempty"`
	Time        ocSessionTime      `json:"time"`
	Title       string             `json:"title,omitempty"`
	Subpath     string             `json:"subpath,omitempty"`
	Permissions []ocPermissionRule `json:"permissions,omitempty"`
	Revert      *ocRevert          `json:"revert,omitempty"`
	Location    ocLocation         `json:"location"`
}

type ocCursor struct {
	Previous *string `json:"previous"`
	Next     *string `json:"next"`
}

type ocSessionsResponse struct {
	Data   []ocSessionInfo `json:"data"`
	Cursor ocCursor        `json:"cursor"`
}

type ocModelInfo struct {
	ID           string `json:"id"`
	ModelID      string `json:"modelID"`
	ProviderID   string `json:"providerID"`
	Name         string `json:"name"`
	Enabled      *bool  `json:"enabled,omitempty"`
	Status       string `json:"status,omitempty"`
	Capabilities struct {
		Tools  bool     `json:"tools"`
		Input  []string `json:"input"`
		Output []string `json:"output"`
	} `json:"capabilities"`
	Variants []struct {
		ID string `json:"id"`
	} `json:"variants"`
	Experimental struct {
		DefaultVariant string `json:"defaultVariant,omitempty"`
	} `json:"experimental"`
	Limit struct {
		Context int64 `json:"context"`
		Input   int64 `json:"input"`
		Output  int64 `json:"output"`
	} `json:"limit"`
}

type ocAgentInfo struct {
	ID           string             `json:"id"`
	Name         string             `json:"name"`
	Description  string             `json:"description,omitempty"`
	Mode         string             `json:"mode"`
	Hidden       bool               `json:"hidden"`
	Disabled     bool               `json:"disabled,omitempty"`
	Color        string             `json:"color,omitempty"`
	Model        *ocModelRef        `json:"model,omitempty"`
	System       string             `json:"system,omitempty"`
	Instructions json.RawMessage    `json:"instructions,omitempty"`
	Steps        int                `json:"steps,omitempty"`
	Permissions  []ocPermissionRule `json:"permissions,omitempty"`
}

type ocCommandInfo struct {
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
}

type ocStructuredError struct {
	Type    string `json:"type"`
	Message string `json:"message"`
	Status  int    `json:"status,omitempty"`
}

type ocToolContent struct {
	Type     string `json:"type"`
	Text     string `json:"text,omitempty"`
	Data     string `json:"data,omitempty"`
	Mime     string `json:"mime,omitempty"`
	MimeType string `json:"mimeType,omitempty"`
	Name     string `json:"name,omitempty"`
}

type ocContextUsage struct {
	SessionID       string `json:"sessionID"`
	ThroughSeq      int64  `json:"throughSeq"`
	Compacted       bool   `json:"compacted"`
	CompactionCount int64  `json:"compactionCount"`
	EstimatedTotal  int64  `json:"estimatedTotal"`
	Window          struct {
		Measured          int64       `json:"measured"`
		Limit             int64       `json:"limit"`
		CompactionTrigger int64       `json:"compactionTrigger"`
		Reserve           int64       `json:"reserve"`
		LastOutput        int64       `json:"lastOutput"`
		LastReasoning     int64       `json:"lastReasoning"`
		Model             *ocModelRef `json:"model,omitempty"`
	} `json:"window"`
	Buckets []struct {
		ID     string `json:"id"`
		Tokens int64  `json:"tokens"`
		Count  int64  `json:"count"`
	} `json:"buckets"`
}

type ocShellInfo struct {
	ID      string `json:"id"`
	Status  string `json:"status"`
	Command string `json:"command"`
	Cwd     string `json:"cwd"`
	PID     int    `json:"pid,omitempty"`
	Exit    *int   `json:"exit,omitempty"`
	Signal  string `json:"signal,omitempty"`
	Time    struct {
		Started   int64 `json:"started"`
		Completed int64 `json:"completed,omitempty"`
	} `json:"time"`
}

type ocShellOutput struct {
	Output    string `json:"output"`
	Cursor    int64  `json:"cursor"`
	Size      int64  `json:"size"`
	Truncated bool   `json:"truncated"`
}

type ocJob struct {
	Kind           string `json:"kind"`
	ID             string `json:"id"`
	SessionID      string `json:"sessionID"`
	Status         string `json:"status"`
	Title          string `json:"title,omitempty"`
	ShellID        string `json:"shellID,omitempty"`
	Command        string `json:"command,omitempty"`
	Persistent     bool   `json:"persistent,omitempty"`
	ChildSessionID string `json:"childSessionID,omitempty"`
	Agent          string `json:"agent,omitempty"`
	Description    string `json:"description,omitempty"`
	Path           string `json:"path,omitempty"`
	Model          string `json:"model,omitempty"`
	Output         string `json:"output,omitempty"`
	Error          string `json:"error,omitempty"`
	Time           struct {
		Started   int64 `json:"started"`
		Completed int64 `json:"completed,omitempty"`
	} `json:"time"`
}

type ocPermissionRequest struct {
	ID        string   `json:"id"`
	SessionID string   `json:"sessionID"`
	Action    string   `json:"action"`
	Resources []string `json:"resources"`
	Save      []string `json:"save,omitempty"`
	Metadata  object   `json:"metadata,omitempty"`
	Message   string   `json:"message,omitempty"`
}

type ocFormOption struct {
	Value       string `json:"value"`
	Label       string `json:"label"`
	Description string `json:"description,omitempty"`
}

type ocFormField struct {
	Key         string         `json:"key"`
	Title       string         `json:"title,omitempty"`
	Description string         `json:"description,omitempty"`
	Required    bool           `json:"required,omitempty"`
	Hidden      bool           `json:"hidden,omitempty"`
	Type        string         `json:"type"`
	Placeholder string         `json:"placeholder,omitempty"`
	Default     any            `json:"default,omitempty"`
	Options     []ocFormOption `json:"options,omitempty"`
	Custom      bool           `json:"custom,omitempty"`
}

type ocFormInfo struct {
	ID        string        `json:"id"`
	SessionID string        `json:"sessionID"`
	Title     string        `json:"title"`
	Metadata  object        `json:"metadata,omitempty"`
	Fields    []ocFormField `json:"fields"`
}

type ocEvent struct {
	Durable *struct {
		Seq int64 `json:"seq"`
	} `json:"durable,omitempty"`
	ID       string          `json:"id"`
	Created  int64           `json:"created"`
	Type     string          `json:"type"`
	Metadata object          `json:"metadata,omitempty"`
	Data     json.RawMessage `json:"data"`
}

type ocMessage struct {
	ID     string `json:"id"`
	Type   string `json:"type"`
	Text   string `json:"text,omitempty"`
	Status string `json:"status,omitempty"`
	Reason string `json:"reason,omitempty"`
	// outcome on idle messages
	Outcome string `json:"outcome,omitempty"`
	// shell message fields
	ShellID string         `json:"shellID,omitempty"`
	Command string         `json:"command,omitempty"`
	Exit    any            `json:"exit,omitempty"`
	Output  *ocShellOutput `json:"output,omitempty"`
	// assistant fields
	Agent    string            `json:"agent,omitempty"`
	Model    *ocModelRef       `json:"model,omitempty"`
	Content  []json.RawMessage `json:"content,omitempty"`
	Cost     *float64          `json:"cost,omitempty"`
	Tokens   *ocTokens         `json:"tokens,omitempty"`
	Summary  string            `json:"summary,omitempty"`
	Finish   string            `json:"finish,omitempty"`
	Snapshot *struct {
		Start string   `json:"start,omitempty"`
		End   string   `json:"end,omitempty"`
		Files []string `json:"files,omitempty"`
	} `json:"snapshot,omitempty"`
	Files []struct {
		Data   string `json:"data,omitempty"`
		Mime   string `json:"mime,omitempty"`
		Name   string `json:"name,omitempty"`
		BlobID string `json:"blobID,omitempty"`
		Hash   string `json:"hash,omitempty"`
	} `json:"files,omitempty"`
	Time struct {
		Created    int64 `json:"created"`
		FirstToken int64 `json:"firstToken,omitempty"`
		Streamed   int64 `json:"streamed,omitempty"`
		Completed  int64 `json:"completed,omitempty"`
	} `json:"time"`
}

type ocAssistantPart struct {
	Type     string          `json:"type"`
	ID       string          `json:"id,omitempty"`
	Name     string          `json:"name,omitempty"`
	Text     string          `json:"text,omitempty"`
	Executed bool            `json:"executed,omitempty"`
	State    json.RawMessage `json:"state,omitempty"`
	Time     struct {
		Created   int64 `json:"created"`
		Ran       int64 `json:"ran,omitempty"`
		Completed int64 `json:"completed,omitempty"`
	} `json:"time"`
}

type ocToolState struct {
	Status   string          `json:"status"`
	Input    object          `json:"input,omitempty"`
	Content  []ocToolContent `json:"content,omitempty"`
	Metadata object          `json:"metadata,omitempty"`
	Error    *struct {
		Message string `json:"message"`
		Type    string `json:"type,omitempty"`
	} `json:"error,omitempty"`
}

type ocPluginInfo struct {
	ID     string `json:"id"`
	Source struct {
		Type     string `json:"type"`
		Target   string `json:"target,omitempty"`
		Version  string `json:"version,omitempty"`
		Path     string `json:"path,omitempty"`
		Outdated bool   `json:"outdated,omitempty"`
		Updating bool   `json:"updating,omitempty"`
	} `json:"source"`
	State struct {
		Status string `json:"status"`
		Error  string `json:"error,omitempty"`
	} `json:"state"`
	Version string `json:"version,omitempty"`
}

type ocSkillInfo struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
	Path        string `json:"path,omitempty"`
	Content     string `json:"content,omitempty"`
}

type ocMcpServer struct {
	Name   string `json:"name"`
	Title  string `json:"title,omitempty"`
	Status struct {
		Status string `json:"status"`
		Error  string `json:"error,omitempty"`
	} `json:"status"`
}

type ocMcpResource struct {
	Server      string `json:"server,omitempty"`
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
	URI         string `json:"uri,omitempty"`
	URITemplate string `json:"uriTemplate,omitempty"`
}

func mapToolKind(name string) string {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "shell", "bash", "pwsh", "terminal", "execute":
		return "execute"
	case "read":
		return "read"
	case "edit", "multiedit", "patch", "apply_patch":
		return "edit"
	case "write":
		return "write"
	case "grep", "glob", "websearch", "search", "find":
		return "search"
	case "webfetch", "fetch":
		return "fetch"
	default:
		return "other"
	}
}

func toolTitle(name string, input object) string {
	if cmd, ok := input["command"].(string); ok && strings.TrimSpace(cmd) != "" && mapToolKind(name) == "execute" {
		return strings.TrimSpace(cmd)
	}
	if name != "" {
		return name
	}
	return "tool"
}

func buildTool(id, name, status string, input object, content []ocToolContent, meta object, errText string) *protocol.Tool {
	kind := mapToolKind(name)
	extra := object{"runtimeId": "opencode"}
	if name != "" {
		extra["name"] = name
	}
	if kind == "execute" {
		extra["toolFormat"] = "command.v1"
	}
	if p := firstString(input, "path", "filePath", "file_path"); p != "" {
		extra["locations"] = []object{{"path": p}}
	}
	tool := &protocol.Tool{
		ID:       id,
		Kind:     kind,
		Title:    toolTitle(name, input),
		Status:   status,
		RawInput: input,
		Extra:    extra,
	}
	var out object
	if len(meta) > 0 {
		out = make(object, len(meta)+2)
		for k, v := range meta {
			if k == "diff" {
				continue
			}
			out[k] = v
		}
		if diff, ok := meta["diff"].(string); ok && strings.TrimSpace(diff) != "" {
			extra["toolFormat"] = "patch.v1"
			tool.Content = appendContentText(tool.Content, diff)
		}
		if _, hasExit := out["exitCode"]; !hasExit {
			if code, ok := meta["exit"]; ok {
				out["exitCode"] = code
			}
		}
	}
	for _, block := range content {
		switch block.Type {
		case "text":
			if block.Text != "" {
				tool.Content = appendContentText(tool.Content, block.Text)
			}
		case "file", "image":
			mime := block.Mime
			if mime == "" {
				mime = block.MimeType
			}
			if block.Data != "" && strings.HasPrefix(mime, "image/") {
				tool.Content = appendContentBlock(tool.Content, object{
					"type": "image", "data": block.Data, "mimeType": mime,
				})
			} else if block.Name != "" {
				tool.Content = appendContentText(tool.Content, block.Name)
			}
		}
	}
	if errText != "" {
		if out == nil {
			out = object{}
		}
		out["error"] = errText
		if tool.Content == nil {
			tool.Content = appendContentText(nil, errText)
		}
	}
	if len(out) > 0 {
		tool.RawOutput = out
	}
	return tool
}

func appendContentText(existing any, text string) []any {
	return appendContentBlock(existing, object{"type": "text", "text": text})
}

func appendContentBlock(existing any, inner object) []any {
	list, _ := existing.([]any)
	return append(list, object{"type": "content", "content": inner})
}

func firstString(m object, keys ...string) string {
	for _, k := range keys {
		if v, ok := m[k].(string); ok && strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

func skillScope(rawPath, cwd string) string {
	switch {
	case strings.HasPrefix(rawPath, "skill://"):
		return "bundled"
	case cwd != "" && filepath.IsAbs(rawPath):
		rel, err := filepath.Rel(filepath.Clean(cwd), filepath.Clean(rawPath))
		if err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			return "project"
		}
	}
	return "user"
}

func exitCodeFloat(v any) (int, bool) {
	switch n := v.(type) {
	case float64:
		return int(n), true
	case int:
		return n, true
	case json.Number:
		if i, err := n.Int64(); err == nil {
			return int(i), true
		}
	}
	return 0, false
}

func intPtr(v int64) *int64 { return &v }

type ocInboxItem struct {
	ID        string `json:"id"`
	SessionID string `json:"sessionID"`
	Type      string `json:"type"`
	Delivery  string `json:"delivery"`
	Time      struct {
		Created int64 `json:"created"`
	} `json:"time"`
	Payload json.RawMessage `json:"payload"`
}

func (item ocInboxItem) extractUser() (text string, imageCount int, blocks []capri.ContentBlock) {
	if len(item.Payload) == 0 {
		return "", 0, nil
	}
	switch item.Type {
	case "user":
		var payload struct {
			Text  string `json:"text"`
			Files []struct {
				URI  string `json:"uri"`
				Data string `json:"data"`
				Mime string `json:"mime"`
			} `json:"files"`
		}
		if json.Unmarshal(item.Payload, &payload) != nil {
			return "", 0, nil
		}
		text = payload.Text
		imageCount = len(payload.Files)
		if text != "" {
			blocks = append(blocks, capri.ContentBlock{"type": "text", "text": text})
		}
		for _, f := range payload.Files {
			if f.Data != "" && f.Mime != "" {
				blocks = append(blocks, capri.ContentBlock{
					"type":     "image",
					"data":     f.Data,
					"mimeType": f.Mime,
				})
				continue
			}
			if strings.HasPrefix(f.URI, "data:") {
				header, b64, ok := strings.Cut(strings.TrimPrefix(f.URI, "data:"), ";base64,")
				if ok && header != "" && b64 != "" {
					blocks = append(blocks, capri.ContentBlock{
						"type":     "image",
						"data":     b64,
						"mimeType": header,
					})
				}
			}
		}
		return text, imageCount, blocks
	case "synthetic":
		var payload struct {
			Text        string `json:"text"`
			Description string `json:"description"`
		}
		if json.Unmarshal(item.Payload, &payload) == nil {
			return cmp.Or(payload.Text, payload.Description), 0, nil
		}
	case "move":
		var payload struct {
			Location ocLocation `json:"location"`
		}
		if json.Unmarshal(item.Payload, &payload) == nil {
			return payload.Location.Directory, 0, nil
		}
	}
	return "", 0, nil
}

func (item ocInboxItem) toProtocol(promptID string) protocol.InboxItem {
	text, imageCount, _ := item.extractUser()
	delivery := item.Delivery
	if delivery != "queue" {
		delivery = "steer"
	}
	return protocol.InboxItem{
		ID:         item.ID,
		Type:       cmp.Or(item.Type, "user"),
		Delivery:   delivery,
		Text:       text,
		ImageCount: imageCount,
		PromptID:   promptID,
		CreatedAt:  item.Time.Created,
	}
}
