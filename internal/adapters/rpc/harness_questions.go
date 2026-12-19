package rpc

import (
	"fmt"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/protocol"
)

// Both runtimes use stable question IDs and option labels. A repeated prompt
// needs distinct keys in the browser's text-keyed answers map.
func userQuestions(params object) []protocol.QuestionItem {
	var input struct{ Questions []protocol.QuestionItem }
	if decodeResult(params, &input) != nil {
		return nil
	}
	titles := map[string]bool{}
	duplicate := false
	for _, q := range input.Questions {
		if q.ID == "" || strings.TrimSpace(q.Title) == "" {
			return nil
		}
		duplicate = duplicate || titles[q.Title]
		titles[q.Title] = true
	}
	if duplicate {
		for i := range input.Questions {
			q := &input.Questions[i]
			q.Title = fmt.Sprintf("%d. %s", i+1, q.Title)
		}
	}
	return input.Questions
}

func (connection *peer) withdrawInteraction(id any) {
	if id != nil && connection.sink.WithdrawInteraction != nil {
		nativeID := fmt.Sprintf("%T:%v", id, id)
		connection.mu.Lock()
		if connection.dshBudget != nil {
			connection.dshBudget.resume(nativeID)
		}
		connection.mu.Unlock()
		connection.sink.WithdrawInteraction(nativeID)
	}
}

func (connection *peer) harnessQuestions(id any, params object) {
	if id == nil {
		connection.withdrawInteraction(params["requestId"])
		return
	}
	req := protocol.Interaction{Kind: protocol.Questions, Questions: userQuestions(params), AllowInput: true}
	connection.ask(id, req, func(answer protocol.Answer) error {
		if answer.Cancelled {
			return connection.reply(id, object{"cancelled": true})
		}
		return connection.reply(id, object{"answers": answer.Answers})
	})
}

func (connection *peer) codexQuestions(id any, params object) {
	questions := userQuestions(params)
	if len(questions) == 0 {
		_ = connection.reply(id, object{"answers": object{}})
		return
	}
	req := protocol.Interaction{Kind: protocol.Questions, Questions: questions, AllowInput: true}
	if len(questions) == 1 && !questions[0].MultiSelect {
		// Preserve the existing single-select card and its optionId/value reply.
		q := questions[0]
		req = protocol.Interaction{Kind: protocol.Question, Title: q.Title, Options: q.Options, AllowInput: true}
		for i := range req.Options {
			req.Options[i].ID = req.Options[i].Label
		}
	}
	connection.ask(id, req, func(answer protocol.Answer) error {
		answers := object{}
		if !answer.Cancelled && req.Kind == protocol.Question {
			answers[questions[0].ID] = object{"answers": []string{answer.Value}}
		}
		for _, item := range answer.Answers {
			values := item.Selected
			if item.Custom != "" {
				values = append(values, item.Custom)
			}
			answers[item.ID] = object{"answers": values}
		}
		return connection.reply(id, object{"answers": answers})
	})
}
