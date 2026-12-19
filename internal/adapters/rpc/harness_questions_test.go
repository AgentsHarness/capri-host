package rpc

import (
	"context"
	"os"
	"testing"
	"testing/synctest"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	"github.com/AgentsHarness/capri-host/internal/response"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func TestDSHTurnBudgetExcludesOverlappingDialogs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, budget := newDSHTurnBudget()
		connection := &peer{dshBudget: budget}
		defer connection.endDSHBudget(budget)
		var answer func(protocol.Answer) error
		connection.sink.Ask = func(req protocol.Interaction, reply func(protocol.Answer) error) {
			answer = reply
		}
		connection.sink.WithdrawInteraction = func(string) {}
		time.Sleep(time.Hour)
		connection.ask(1, protocol.Interaction{Kind: protocol.Questions}, func(protocol.Answer) error { return nil })
		time.Sleep(24 * time.Hour)
		connection.ask(2, protocol.Interaction{Kind: protocol.Permission}, func(protocol.Answer) error { return nil })
		connection.withdrawInteraction(1)
		time.Sleep(2 * time.Hour)
		if err := answer(protocol.Answer{Cancelled: true}); err != nil {
			t.Fatal(err)
		}
		connection.ask(1, protocol.Interaction{Kind: protocol.Questions}, func(protocol.Answer) error { return nil })
		time.Sleep(time.Hour - time.Millisecond)
		if ctx.Err() != nil {
			t.Fatal("dialog wait consumed the turn budget")
		}
		time.Sleep(time.Millisecond)
		synctest.Wait()
		if context.Cause(ctx) != context.DeadlineExceeded {
			t.Fatal("active execution did not time out")
		}
	})
}

func TestNativeQuestionReplies(t *testing.T) {
	for _, kind := range []string{"dsh", "codex"} {
		t.Run(kind, func(t *testing.T) {
			bin, err := os.Executable()
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			driver := &Driver{Kind: kind, Bin: bin, Env: []string{"CAPRI_TEST_RPC_CHILD=" + kind}}
			results := make(chan object, 4)
			sink := protocol.Sink{Ask: func(req protocol.Interaction, reply func(protocol.Answer) error) {
				row := response.Pending("capri", "request", req, time.Now())
				if !response.Valid(req) {
					t.Errorf("invalid card: %+v", req)
				}
				if row.InteractionKind == "question" {
					q := row.Params["questions"].([]any)[0].(object)
					if q["options"].([]any)[0].(object)["preview"] != "# Plan" {
						t.Error("plan text unavailable on review card")
					}
				}
				answer, err := response.Decode(req, capri.ClientResponse{Result: <-results})
				if err != nil {
					t.Error(err)
				}
				if err := reply(answer); err != nil {
					t.Error(err)
				}
			}}
			p, opened, err := driver.Open(ctx, protocol.OpenOptions{ID: "capri", Cwd: t.TempDir()}, sink)
			if err != nil {
				t.Fatal(err)
			}
			defer p.Close()
			method, key := "_capri/questions", "sessionId"
			want := object{"answers": []object{{"id": "city", "selected": []string{"Tokyo"}}, {"id": "pet", "selected": []string{}, "custom": "alpaca"}}}
			dismissed := object{"cancelled": true}
			if kind == "codex" {
				method, key = "item/tool/requestUserInput", "threadId"
				want = object{"answers": object{"city": object{"answers": []string{"Tokyo"}}, "pet": object{"answers": []string{"alpaca"}}}}
				dismissed = object{"answers": object{}}
			}
			var requests []object
			add := func(id string, questions []object, result, expected object) {
				results <- result
				requests = append(requests, object{
					"frame": object{"method": method, "id": id, "params": object{key: opened.NativeID, "questions": questions}},
					"want":  object{"jsonrpc": "2.0", "id": id, "result": expected},
				})
			}
			questions := []object{
				{"id": "city", "question": "City?", "options": []object{{"label": "Tokyo", "description": "Japan"}}},
				{"id": "pet", "question": "Pet?"},
			}
			add("batch", questions, object{"outcome": "accepted", "answers": object{"City?": []string{"Tokyo"}, "Pet?": []string{"Other"}},
				"annotations": object{"Pet?": object{"notes": "alpaca"}}}, want)
			add("cancel", questions, object{"outcome": "cancelled"}, dismissed)
			if kind == "dsh" {
				plan := []object{{"id": "review", "question": "Approve?", "detail": "# Plan", "intent": object{"kind": "plan-review", "approve": "Approve"},
					"options": []object{{"label": "Revise"}, {"label": "Approve"}}}}
				add("revise", plan, object{"outcome": "accepted", "answers": object{"Approve?": []string{"Other"}}, "annotations": object{"Approve?": object{"notes": "Approve"}}},
					object{"answers": []object{{"id": "review", "selected": []string{}, "custom": "Approve"}}})
				add("approve", plan, object{"outcome": "accepted", "answers": object{"Approve?": []string{"Approve"}}, "annotations": object{"Approve?": object{"preview": "# Plan"}}},
					object{"answers": []object{{"id": "review", "selected": []string{"Approve"}}}})
			}
			if _, err := call(driver.client, ctx, "fixture/ask", object{"requests": requests}); err != nil {
				t.Fatal(err)
			}
		})
	}
}
