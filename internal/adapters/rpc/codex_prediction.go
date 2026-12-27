package rpc

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

// The desktop app receives the prediction instructions from its remote
// configuration. Use the same sample result contract with a local prompt.
const predictionPrompt = `Predict the single most likely next message from the user, based on the conversation so far.
Write a short, editable draft in the user's language, tone and point of view. Do not answer as the assistant or call tools.
If the next step is unclear, the task is finished, or the message would invent facts, preferences, or authorization, set suggestion to null.
Return only JSON matching this schema: {"type":"object","properties":{"suggestion":{"type":["string","null"]}},"required":["suggestion"],"additionalProperties":false}.`

func (s *codexState) canPredict() bool {
	return s.modelProvider == "openai" && (s.plan == nil || !*s.plan)
}

func (p *peer) requestPrediction(ctx context.Context, source string, catchUp bool) (object, error) {
	if source == "" {
		return nil, protocol.ErrInvalid
	}
	// Panes share one request per turn, including an abstention. A pane
	// returning after the live event can still read the cached suggestion.
	p.mu.Lock()
	if p.turn != "" || source != p.codex.completedTurn || !p.codex.canPredict() {
		p.mu.Unlock()
		return nil, protocol.ErrConflict
	}
	if p.codex.predictionTurn == source {
		text := p.codex.predictionText
		p.mu.Unlock()
		if text != "" {
			return object{"sourceTurnId": source, "prediction": text}, nil
		}
		return object{}, nil
	}
	p.codex.predictionTurn = source
	p.mu.Unlock()

	trigger := "live"
	if catchUp {
		trigger = "catch_up"
	}
	if err := p.samplePrediction(ctx, source, trigger); err != nil {
		p.mu.Lock()
		if p.codex.predictionTurn == source {
			p.codex.predictionTurn = ""
		}
		p.mu.Unlock()
		return nil, err
	}
	return object{}, nil
}

func (p *peer) samplePrediction(ctx context.Context, source, trigger string) error {
	params := object{
		"threadId": p.id, "expectedTurnId": source, "prompt": predictionPrompt,
		"threadSource": "composer_predictions", "turnTrigger": "composer_predictions",
		"disableMcp": true, "interruptOnCancel": true,
		"responsesapiClientMetadata": object{
			"prediction_source_thread_id": p.id,
			"prediction_source_turn_id":   source,
			"prediction_trigger":          trigger,
		},
	}
	var requestID string
	wait, err := p.client.BeginTrackedCall(ctx, object{"jsonrpc": "2.0", "method": "thread/sample", "params": params}, func(id string) {
		requestID = id
	})
	if err != nil {
		return err
	}
	// Waiting under the session's operation lock would delay the user's next prompt.
	sample, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	p.mu.Lock()
	p.codex.cancelSample = cancel
	if p.turn != "" || p.codex.completedTurn != source {
		cancel()
	}
	p.mu.Unlock()
	go func() {
		defer cancel()
		response, err := wait(sample)
		if sample.Err() != nil {
			cleanup, stop := context.WithTimeout(context.Background(), 2*time.Second)
			defer stop()
			_, _ = call(p.client, cleanup, "thread/sample/cancel", object{"requestId": requestID})
			return
		}
		if err == nil {
			p.emitPrediction(source, response)
		}
	}()
	return nil
}

func (p *peer) emitPrediction(source string, response object) {
	if source == "" || response["sourceTurnId"] != source {
		return
	}
	text, ok := parsePredictionSuggestion(stdio.Text(response["text"]))
	if !ok {
		return
	}
	p.mu.Lock()
	current := p.turn == "" && source == p.codex.completedTurn && source == p.codex.predictionTurn && p.codex.canPredict()
	if current {
		p.codex.predictionText = text
	}
	p.mu.Unlock()
	if current {
		p.sink.Emit(protocol.Event{Type: protocol.Prediction, PredictionTurnID: source, Text: text})
	}
}

// thread/sample does not enforce a structured output schema, so models may
// wrap the JSON object in markdown code fences. Unwrap a single outer fence
// before strict JSON decoding.
func parsePredictionSuggestion(raw string) (string, bool) {
	payload := strings.TrimSpace(raw)
	if strings.HasPrefix(payload, "```") && strings.HasSuffix(payload, "```") {
		if nl := strings.IndexByte(payload, '\n'); nl > 0 && nl < len(payload)-3 {
			payload = strings.TrimSpace(payload[nl+1 : len(payload)-3])
		}
	}
	var result struct {
		Suggestion string `json:"suggestion"`
	}
	if json.Unmarshal([]byte(payload), &result) != nil {
		return "", false
	}
	text := strings.TrimSpace(result.Suggestion)
	return text, text != ""
}
