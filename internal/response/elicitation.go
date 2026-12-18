package response

import (
	"fmt"
	"math"
	"net/url"
	"slices"
	"unicode/utf8"

	"github.com/AgentsHarness/capri-host/internal/protocol"
)

func validElicitation(params map[string]any) bool {
	switch params["mode"] {
	case "url":
		raw, _ := params["url"].(string)
		address, err := url.Parse(raw)
		return err == nil && address.Hostname() != "" && (address.Scheme == "http" || address.Scheme == "https") && address.User == nil
	case "form":
		schema, _ := params["requestedSchema"].(map[string]any)
		props, _ := schema["properties"].(map[string]any)
		return props != nil && (schema["type"] == nil || schema["type"] == "object")
	}
	return false
}

// Check the typed browser response against the original, session-bound schema
// before claiming the card. A rejected edit must leave it available to retry.
func decodeElicitation(params, result map[string]any) (protocol.Answer, error) {
	invalid := fmt.Errorf("%w: MCP 应答格式无效", protocol.ErrInvalid)
	switch result["outcome"] {
	case "cancel":
		if len(result) == 1 {
			return protocol.Answer{Cancelled: true}, nil
		}
	case "decline":
		if len(result) == 1 {
			return protocol.Answer{OptionID: "decline"}, nil
		}
	case "accept":
		if params["mode"] == "url" && len(result) == 1 {
			return protocol.Answer{OptionID: "accept"}, nil
		}
		content, _ := result["content"].(map[string]any)
		if params["mode"] != "form" || len(result) != 2 || content == nil {
			return protocol.Answer{}, invalid
		}
		schema, _ := params["requestedSchema"].(map[string]any)
		props, _ := schema["properties"].(map[string]any)
		required, _ := schema["required"].([]any)
		for _, key := range required {
			name, ok := key.(string)
			if !ok || content[name] == nil {
				return protocol.Answer{}, fmt.Errorf("%w: 请填写 %s", protocol.ErrInvalid, name)
			}
		}
		for name, value := range content {
			spec, _ := props[name].(map[string]any)
			if spec == nil || !validField(value, spec) {
				return protocol.Answer{}, fmt.Errorf("%w: 请检查 %s 的类型或取值范围", protocol.ErrInvalid, name)
			}
		}
		return protocol.Answer{OptionID: "accept", Content: content}, nil
	}
	return protocol.Answer{}, invalid
}

func within(value float64, spec map[string]any, low, high string) bool {
	if v, ok := spec[low].(float64); ok && value < v {
		return false
	}
	if v, ok := spec[high].(float64); ok && value > v {
		return false
	}
	return true
}

func validChoice(value string, spec map[string]any) bool {
	if values, ok := spec["enum"].([]any); ok {
		return slices.Contains(values, any(value))
	}
	for _, key := range []string{"oneOf", "anyOf"} {
		if entries, ok := spec[key].([]any); ok {
			return slices.ContainsFunc(entries, func(entry any) bool {
				option, _ := entry.(map[string]any)
				return option["const"] == value
			})
		}
	}
	return true
}

func validField(value any, spec map[string]any) bool {
	switch spec["type"] {
	case "boolean":
		_, ok := value.(bool)
		return ok
	case "string", nil:
		text, ok := value.(string)
		return ok && within(float64(utf8.RuneCountInString(text)), spec, "minLength", "maxLength") && validChoice(text, spec)
	case "number", "integer":
		n, ok := value.(float64)
		if !ok || math.IsNaN(n) || math.IsInf(n, 0) || !within(n, spec, "minimum", "maximum") {
			return false
		}
		return spec["type"] != "integer" || math.Trunc(n) == n && math.Abs(n) <= 1<<53-1
	case "array":
		values, ok := value.([]any)
		items, _ := spec["items"].(map[string]any)
		if !ok || items == nil || !within(float64(len(values)), spec, "minItems", "maxItems") {
			return false
		}
		seen := map[string]bool{}
		for _, item := range values {
			v, ok := item.(string)
			if !ok || seen[v] || !validChoice(v, items) {
				return false
			}
			seen[v] = true
		}
		return true
	}
	return false
}
