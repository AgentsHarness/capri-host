package runtime

import (
	"errors"
	"reflect"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/protocol"
)

func TestQuestionAnswersValidateBeforeClaim(t *testing.T) {
	d := &testDriver{kind: "custom"}
	host := newTestManager(t.TempDir(), d)
	defer host.Shutdown()
	id := createForTest(t, host, d.kind, t.TempDir())
	prompt := protocol.Interaction{NativeID: "batch", Kind: protocol.Questions, AllowInput: true, Questions: []protocol.QuestionItem{
		{ID: "fruit", Title: "Fruit?", Options: []protocol.Option{{Label: "Pear", Description: "Green"}}},
		{ID: "cities", Title: "Cities?", MultiSelect: true, Options: []protocol.Option{{Label: "Tokyo"}, {Label: "Lima"}}},
	}}
	var replies []protocol.Answer
	reply := func(answer protocol.Answer) error { replies = append(replies, answer); return nil }
	d.get(id).ask(prompt, reply)
	row := host.Snapshot().PendingRequests[0]
	questions := row.Params["questions"].([]any)
	option := questions[0].(map[string]any)["options"].([]any)[0].(map[string]any)
	if row.InteractionKind != "questions" || questions[1].(map[string]any)["multiSelect"] != true || option["description"] != "Green" {
		t.Fatal(row)
	}
	prompt.Questions[0].Options[0].Label = "Changed"
	prompt.Questions[1].MultiSelect = false
	for _, answers := range []map[string][]string{
		{"Fruit?": {"Pear"}},
		{"Fruit?": {"Changed"}, "Cities?": {"Lima"}},
		{"Fruit?": {"Pear", "Pear"}, "Cities?": {"Lima"}},
		{"Fruit?": {"Pear"}, "Cities?": {"Lima", "Lima"}},
		{"Fruit?": {"Pear"}, "Cities?": {"Other"}},
		{"Fruit?": {"Pear"}, "Unexpected": {"Lima"}},
	} {
		result := map[string]any{"outcome": "accepted", "answers": answers}
		if err := host.RespondInteraction(answerFor(row, result)); !errors.Is(err, protocol.ErrInvalid) {
			t.Fatal(answers, err)
		}
	}
	result := map[string]any{
		"outcome":     "accepted",
		"answers":     map[string]any{"Cities?": []any{"Lima", "Tokyo", "Other"}, "Fruit?": []any{"Pear"}},
		"annotations": map[string]any{"Cities?": map[string]any{"notes": "Berlin"}},
	}
	if err := host.RespondInteraction(answerFor(row, result)); err != nil {
		t.Fatal(err)
	}
	want := []protocol.QuestionAnswer{{ID: "fruit", Selected: []string{"Pear"}}, {ID: "cities", Selected: []string{"Lima", "Tokyo"}, Custom: "Berlin"}}
	if len(replies) != 1 || !reflect.DeepEqual(replies[0].Answers, want) || len(host.Snapshot().PendingRequests) != 0 {
		t.Fatal(replies)
	}
}

func TestWithdrawInteractionKeepsOtherRequests(t *testing.T) {
	d := &testDriver{kind: "custom"}
	host := newTestManager(t.TempDir(), d)
	defer host.Shutdown()
	id := createForTest(t, host, d.kind, t.TempDir())
	ask := func(nativeID string, kind protocol.InteractionKind) {
		d.get(id).ask(protocol.Interaction{NativeID: nativeID, Kind: kind, Title: nativeID, Options: []protocol.Option{{ID: "decline", Label: "No"}}}, func(protocol.Answer) error {
			t.Error("withdrawing an interaction wrote to the peer")
			return nil
		})
	}
	ask("first", protocol.Permission)
	first := host.Snapshot().PendingRequests[0]
	ask("second", protocol.Question)
	s := host.sessions[id]
	s.withdrawInteraction(s.generation-1, "second")
	s.withdrawInteraction(s.generation, "first")
	pending := host.Snapshot().PendingRequests
	if len(pending) != 1 || pending[0].RequestID == first.RequestID {
		t.Fatal(pending)
	}
	if err := host.RespondInteraction(answerFor(first, map[string]any{"outcome": "cancelled"})); !errors.Is(err, protocol.ErrNotFound) {
		t.Fatal(err)
	}
	s.withdrawInteraction(s.generation, "second")
	if len(host.Snapshot().PendingRequests) != 0 {
		t.Fatal("question still pending")
	}
}
