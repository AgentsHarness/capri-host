package server

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// ── POST /api/host/goal/* — host-side goal engine ─────────────────────────

func TestGoalEndpointsLifecycle(t *testing.T) {
	s, b := newFakeAgentServer(t)
	createActiveSession(t, s)

	// Subscribe to goal_updated broadcasts to verify the wire events.
	evCh, unsub := b.Subscribe()
	defer unsub()

	// set → active
	rec := postJSON(t, s, capri.HostGoalSetPath, `{"sessionId":"sess-new","objective":"修复登录模块","tokenBudget":500000}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("set status = %d, body=%s", rec.Code, rec.Body.String())
	}
	m := decodeBody(t, rec)
	if m["ok"] != true {
		t.Fatalf("set resp = %s, want ok:true", rec.Body.String())
	}
	g, _ := m["goal"].(map[string]any)
	if g["status"] != "active" || g["objective"] != "修复登录模块" {
		t.Fatalf("set goal = %v, want active with objective", g)
	}
	if g["token_budget"] != float64(500000) {
		t.Fatalf("set token_budget = %v, want 500000", g["token_budget"])
	}
	if g["started_at"] == nil || g["elapsed_ms"] == nil {
		t.Fatalf("set goal missing timing fields: %v", g)
	}

	// status → still active, instant (no agent round-trip)
	rec = postJSON(t, s, capri.HostGoalStatusPath, `{"sessionId":"sess-new"}`)
	g = goalFrom(t, rec)
	if g["status"] != "active" {
		t.Fatalf("status goal = %v, want active", g)
	}

	// pause → user_paused
	rec = postJSON(t, s, capri.HostGoalPausePath, `{"sessionId":"sess-new"}`)
	g = goalFrom(t, rec)
	if g["status"] != "user_paused" {
		t.Fatalf("pause goal = %v, want user_paused", g)
	}

	// pause again → 409
	rec = postJSON(t, s, capri.HostGoalPausePath, `{"sessionId":"sess-new"}`)
	if rec.Code != http.StatusConflict {
		t.Fatalf("double-pause status = %d, body=%s", rec.Code, rec.Body.String())
	}

	// resume → active
	rec = postJSON(t, s, capri.HostGoalResumePath, `{"sessionId":"sess-new"}`)
	g = goalFrom(t, rec)
	if g["status"] != "active" {
		t.Fatalf("resume goal = %v, want active", g)
	}

	// clear → cleared
	rec = postJSON(t, s, capri.HostGoalClearPath, `{"sessionId":"sess-new"}`)
	g = goalFrom(t, rec)
	if g["status"] != "cleared" {
		t.Fatalf("clear goal = %v, want cleared", g)
	}

	// status after clear → still cleared
	rec = postJSON(t, s, capri.HostGoalStatusPath, `{"sessionId":"sess-new"}`)
	g = goalFrom(t, rec)
	if g["status"] != "cleared" {
		t.Fatalf("status after clear = %v, want cleared", g)
	}

	// resume on cleared → 409 (not paused)
	rec = postJSON(t, s, capri.HostGoalResumePath, `{"sessionId":"sess-new"}`)
	if rec.Code != http.StatusConflict {
		t.Fatalf("resume-cleared status = %d, body=%s", rec.Code, rec.Body.String())
	}

	// Every mutation (set/pause/resume/clear — status is a snapshot query
	// and does not broadcast) emitted a goal_updated typed event.
	deadline := time.After(2 * time.Second)
	saw := 0
	for saw < 4 {
		select {
		case ev := <-evCh:
			if ev["type"] == "goal_updated" {
				saw++
				if _, ok := ev["update"].(map[string]any); !ok {
					t.Fatalf("goal_updated without update map: %v", ev)
				}
			}
		case <-deadline:
			t.Fatalf("only saw %d goal_updated events, want >= 4", saw)
		}
	}
}

func TestGoalSetValidation(t *testing.T) {
	s, _ := newFakeAgentServer(t)

	// Missing session ID → 400.
	rec := postJSON(t, s, capri.HostGoalSetPath, `{"objective":"x"}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("no-session status = %d, body=%s", rec.Code, rec.Body.String())
	}

	createActiveSession(t, s)

	// Empty objective → 400.
	rec = postJSON(t, s, capri.HostGoalSetPath, `{"sessionId":"sess-new","objective":"  "}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("empty-objective status = %d, body=%s", rec.Code, rec.Body.String())
	}
	m := decodeBody(t, rec)
	if !strings.Contains(m["error"].(string), "缺少目标描述") {
		t.Fatalf("resp = %s, want 缺少目标描述", rec.Body.String())
	}

	// status with no goal → goal null (not an error).
	rec = postJSON(t, s, capri.HostGoalStatusPath, `{"sessionId":"sess-new"}`)
	m = decodeBody(t, rec)
	if m["ok"] != true {
		t.Fatalf("empty status resp = %s, want ok:true", rec.Body.String())
	}
	if m["goal"] != nil {
		t.Fatalf("empty status goal = %v, want null", m["goal"])
	}

	// pause/clear with no goal → 404.
	for _, path := range []string{capri.HostGoalPausePath, capri.HostGoalClearPath, capri.HostGoalResumePath} {
		rec = postJSON(t, s, path, `{"sessionId":"sess-new"}`)
		if rec.Code != http.StatusNotFound && rec.Code != http.StatusConflict {
			t.Fatalf("%s no-goal status = %d, body=%s", path, rec.Code, rec.Body.String())
		}
	}
}

// goalFrom decodes a {ok, goal} response and returns the goal map.
func goalFrom(t *testing.T, rec *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body=%s", rec.Code, rec.Body.String())
	}
	m := decodeBody(t, rec)
	if m["ok"] != true {
		t.Fatalf("resp = %s, want ok:true", rec.Body.String())
	}
	g, _ := m["goal"].(map[string]any)
	if g == nil {
		t.Fatalf("resp = %s, want goal map", rec.Body.String())
	}
	return g
}

// TestGoalSessionBinding — goals are per session: two sessions can each
// own a goal; status/pause/resume/clear only touch the named session and
// leave every other session's goal alone.
func TestGoalSessionBinding(t *testing.T) {
	s, _ := newFakeAgentServer(t)
	sid := createActiveSession(t, s) // fake agent answers session/new with "sess-new"
	sidJSON := `"sessionId":"` + sid + `"`

	// set with the explicit sessionId → that session owns the goal.
	rec := postJSON(t, s, capri.HostGoalSetPath, `{"objective":"修复登录模块",`+sidJSON+`}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("set status = %d, body=%s", rec.Code, rec.Body.String())
	}
	if g := goalFrom(t, rec); g["status"] != "active" {
		t.Fatalf("set goal = %v, want active", g)
	}

	// The bound sessionId sees the goal…
	rec = postJSON(t, s, capri.HostGoalStatusPath, `{`+sidJSON+`}`)
	if g := goalFrom(t, rec); g["status"] != "active" {
		t.Fatalf("status(bound sid) goal = %v, want active", g)
	}

	// …another session has no goal: status returns null (not an error).
	rec = postJSON(t, s, capri.HostGoalStatusPath, `{"sessionId":"other-sess"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("status(other sid) code = %d, want 200, body=%s", rec.Code, rec.Body.String())
	}
	if m := decodeBody(t, rec); m["goal"] != nil {
		t.Fatalf("status(other sid) goal = %v, want null", m["goal"])
	}

	// pause/resume/clear on a session with no goal keep their no-goal
	// semantics (pause 409; resume/clear 404) and leave the first
	// session's goal untouched.
	for path, want := range map[string]int{
		capri.HostGoalPausePath:  http.StatusConflict,
		capri.HostGoalResumePath: http.StatusNotFound,
		capri.HostGoalClearPath:  http.StatusNotFound,
	} {
		rec = postJSON(t, s, path, `{"sessionId":"other-sess"}`)
		if rec.Code != want {
			t.Fatalf("%s(other sid) code = %d, want %d, body=%s", path, rec.Code, want, rec.Body.String())
		}
	}
	if g := goalFrom(t, postJSON(t, s, capri.HostGoalStatusPath, `{`+sidJSON+`}`)); g["status"] != "active" {
		t.Fatalf("goal must survive other-session ops, status = %v", g["status"])
	}

	// pause on the bound session works.
	if g := goalFrom(t, postJSON(t, s, capri.HostGoalPausePath, `{`+sidJSON+`}`)); g["status"] != "user_paused" {
		t.Fatalf("pause(bound sid) goal = %v, want user_paused", g)
	}

	// /goal set on another session adds a second independent goal.
	rec = postJSON(t, s, capri.HostGoalSetPath, `{"objective":"新目标","sessionId":"other-sess"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("second-set status = %d, body=%s", rec.Code, rec.Body.String())
	}
	if g := goalFrom(t, rec); g["objective"] != "新目标" {
		t.Fatalf("second goal = %v, want 新目标", g)
	}
	if g := goalFrom(t, postJSON(t, s, capri.HostGoalStatusPath, `{`+sidJSON+`}`)); g["status"] != "user_paused" {
		t.Fatalf("first status after second set = %v, want user_paused", g["status"])
	}
	if g := goalFrom(t, postJSON(t, s, capri.HostGoalStatusPath, `{"sessionId":"other-sess"}`)); g["status"] != "active" {
		t.Fatalf("second status = %v, want active", g["status"])
	}

	// clear on the second session leaves the first alone.
	if g := goalFrom(t, postJSON(t, s, capri.HostGoalClearPath, `{"sessionId":"other-sess"}`)); g["status"] != "cleared" {
		t.Fatalf("clear(second sid) = %v, want cleared", g["status"])
	}
	if g := goalFrom(t, postJSON(t, s, capri.HostGoalStatusPath, `{"sessionId":"other-sess"}`)); g["status"] != "cleared" {
		t.Fatalf("status(second sid) after clear = %v, want cleared", g["status"])
	}
	if g := goalFrom(t, postJSON(t, s, capri.HostGoalStatusPath, `{`+sidJSON+`}`)); g["status"] != "user_paused" {
		t.Fatalf("first status after second clear = %v, want user_paused", g["status"])
	}

	if rec := postJSON(t, s, capri.HostGoalStatusPath, `{}`); rec.Code != 400 {
		t.Fatalf("unscoped status = %d", rec.Code)
	}
}

// TestSessionUpdatesIncludesGoal — history replay carries the session's
// goal snapshot (null when there is none), so the FE needs no separate
// /api/host/goal/status call and no local goal-session marker.
func TestSessionUpdatesIncludesGoal(t *testing.T) {
	s, _ := newFakeAgentServer(t)
	sid := createActiveSession(t, s)

	// No goal → the key is present with null.
	rec := postJSON(t, s, "/api/session-updates", `{"sessionId":"`+sid+`","cwd":"/ws"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("session-updates status = %d, body=%s", rec.Code, rec.Body.String())
	}
	m := decodeBody(t, rec)
	if _, ok := m["goal"]; !ok {
		t.Fatalf("session-updates resp missing goal key: %s", rec.Body.String())
	}
	if m["goal"] != nil {
		t.Fatalf("session-updates goal = %v, want null", m["goal"])
	}

	if rec := postJSON(t, s, capri.HostGoalSetPath, `{"objective":"修复登录模块","sessionId":"`+sid+`"}`); rec.Code != http.StatusOK {
		t.Fatalf("goal set status = %d, body=%s", rec.Code, rec.Body.String())
	}

	rec = postJSON(t, s, "/api/session-updates", `{"sessionId":"`+sid+`","cwd":"/ws"}`)
	m = decodeBody(t, rec)
	g, _ := m["goal"].(map[string]any)
	if g == nil || g["status"] != "active" || g["objective"] != "修复登录模块" {
		t.Fatalf("session-updates goal = %v, want active 修复登录模块", m["goal"])
	}

	// Another session's replay must not see this goal.
	rec = postJSON(t, s, "/api/session-updates", `{"sessionId":"other-sess","cwd":"/ws"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("other session-updates status = %d, body=%s", rec.Code, rec.Body.String())
	}
	if m := decodeBody(t, rec); m["goal"] != nil {
		t.Fatalf("other session goal = %v, want null", m["goal"])
	}
}
