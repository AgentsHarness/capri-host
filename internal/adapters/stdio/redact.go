package stdio

import (
	"net/url"
	"regexp"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/protocol"
)

var (
	configURL    = regexp.MustCompile(`(?i)(?:https?|wss?|ssh)://[^\s<>"']+`)
	inlineSecret = regexp.MustCompile(`(?i)(\btoken\b["']?\s*[:=]\s*|\b(?:bearer|basic|api[-_]?key|(?:access[-_]?|refresh[-_]?|auth[-_]?)token|client[-_]?secret|password|cookie)\b["']?\s*(?:[:=]\s*|\s+))["']?[^"'\s,;]+["']?`)
	secretKey    = regexp.MustCompile(`(?:apikey|token|secret|password|privatekey|credentials?|authorization|cookies?|headers?)$`)
	normalizeKey = strings.NewReplacer("_", "", "-", "", ".", "")
)

// Only use this on diagnostic text and configuration, not on prompts,
// exported conversations, media or authorization links that must be opened.
func RedactText(text string) string {
	text = configURL.ReplaceAllStringFunc(text, func(raw string) string {
		u, err := url.Parse(raw)
		if err != nil {
			return "[URL]"
		}
		u.User = nil
		u.RawQuery, u.Fragment, u.RawFragment = "", "", ""
		u.ForceQuery = false
		return u.String()
	})
	return inlineSecret.ReplaceAllString(text, "$1***")
}

// TOML tables and settings paths can arrive as a single dotted key.
// An environment or headers table may contain arbitrary names below it.
func privateConfigKey(key string) bool {
	if protocol.AccountOperation(key) {
		return true
	}
	for part := range strings.SplitSeq(key, ".") {
		name := strings.ToLower(normalizeKey.Replace(strings.Trim(part, ` "'`)))
		switch name {
		case "pagetoken", "nextpagetoken", "previouspagetoken":
			continue
		case "tokens", "oauth", "env", "envvars", "environment", "environmentvariables", "auth", "args", "argv", "loginpolicy", "secrets":
			return true
		}
		if secretKey.MatchString(name) {
			return true
		}
	}
	return false
}

// Drop entire maps and argument lists whose entries can contain arbitrary
// credential names. Handle typed layers as well as decoded JSON arrays.
func RedactConfig(value any) any {
	switch data := value.(type) {
	case string:
		return RedactText(data)
	case []any:
		for i, item := range data {
			data[i] = RedactConfig(item)
		}
	case []map[string]any:
		for _, item := range data {
			RedactConfig(item)
		}
	case map[string]any:
		for key, item := range data {
			if privateConfigKey(key) {
				delete(data, key)
			} else {
				data[key] = RedactConfig(item)
			}
		}
	}
	return value
}
