package acp

// Private cards keep their native outcome names and payloads. Validate before
// claiming the request, then forward the original object including annotations.
func (cr *clientRequest) validResult(result map[string]any) bool {
	outcome, _ := result["outcome"].(string)
	switch cr.kind {
	case "question", "questions":
		if outcome == "cancelled" {
			return len(result) == 1
		}
		return validInterview(cr.Params, result, outcome)
	case "plan":
		if _, present := result["feedback"]; present {
			_, text := result["feedback"].(string)
			return text && outcome == "cancelled" && len(result) == 2
		}
		return len(result) == 1 && (outcome == "approved" || outcome == "abandoned" || outcome == "cancelled")
	case "folder_trust":
		return len(result) == 1 && (outcome == "trust" || outcome == "reject" || outcome == "cancelled")
	case "diff_review":
		_, approved := result["approved"].(bool)
		_, comments := result["comments"].(string)
		return approved && (len(result) == 1 || len(result) == 2 && comments) || len(result) == 1 && outcome == "cancelled"
	case "mcp_elicit":
		_, content := result["content"].(map[string]any)
		return len(result) == 1 && (outcome == "accept" || outcome == "decline" || outcome == "cancel") || len(result) == 2 && outcome == "accept" && content
	}
	return false
}

func validInterview(params, result map[string]any, outcome string) bool {
	partial := outcome == "skip_interview" || outcome == "chat_about_this"
	questions, _ := params["questions"].([]any)
	answers, _ := result["answers"].(map[string]any)
	annotations, valid := result["annotations"].(map[string]any)
	if !valid && result["annotations"] != nil || len(questions) == 0 {
		return false
	}
	if partial {
		if params["mode"] != "plan" || len(result) != 2 {
			return false
		}
		answers, valid = result["partial_answers"].(map[string]any)
		if !valid {
			return false
		}
	} else if outcome != "accepted" || len(answers) != len(questions) || len(result) != 2 && !(len(result) == 3 && valid) {
		return false
	}
	known := map[string]bool{}
	for _, raw := range questions {
		q, _ := raw.(map[string]any)
		title, ok := q["question"].(string)
		if !ok || known[title] {
			return false
		}
		known[title] = true
		values, _ := answers[title].([]any)
		if partial {
			value, answered := answers[title]
			if !answered {
				continue
			}
			values = []any{value}
		}
		if len(values) == 0 || len(values) > 1 && q["multiSelect"] != true {
			return false
		}
		options, _ := q["options"].([]any)
		labels := map[string]int{}
		for _, raw := range options {
			opt, _ := raw.(map[string]any)
			label, _ := opt["label"].(string)
			labels[label]++
		}
		note, _ := annotations[title].(map[string]any)
		seen := map[string]bool{}
		for _, raw := range values {
			value, ok := raw.(string)
			if !ok || value == "" || seen[value] {
				return false
			}
			seen[value] = true
			if value == "Other" && labels[value] == 0 && params["allowInput"] != false {
				if _, ok := note["notes"].(string); !partial && !ok {
					return false
				}
			} else if labels[value] != 1 {
				return false
			}
		}
	}
	for title := range answers {
		if !known[title] {
			return false
		}
	}
	for title, raw := range annotations {
		note, ok := raw.(map[string]any)
		if !known[title] || !ok {
			return false
		}
		for _, value := range note {
			if _, ok := value.(string); !ok {
				return false
			}
		}
	}
	return true
}
