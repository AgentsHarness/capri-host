package server

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func TestIdempotencyOwnerRoutes(t *testing.T) {
	for _, path := range []string{
		capri.ExtensionPrefix + "other/action", capri.GrokMemoryTogglePath, capri.HostGoalSetPath,
		capri.QueueEditPath, capri.RespondPath,
	} {
		t.Run(path, func(t *testing.T) {
			for _, rootFirst := range []bool{false, true} {
				s, _ := newIdemTestServer(t, "")
				var hits atomic.Int32
				chain := s.withIdempotency(countingJSONHandler(&hits))
				const query = "?id=x%2Fy&mode=1"
				direct := idemRequest("POST", path+query, `{ "text": "<a>" }`, "same", "")
				root := idemRequest("POST", path+query, `{"text":"\u003ca\u003e"}`, "same", "root")
				root.RequestURI = "" // in-process Hub relay
				first, retry := direct, root
				if rootFirst {
					first, retry = root, direct
				}
				chain.ServeHTTP(httptest.NewRecorder(), first)
				res := httptest.NewRecorder()
				chain.ServeHTTP(res, retry)
				if res.Code != 200 || res.Header().Get(idemHeaderReplay) != "true" || res.Body.String() != `{"n":1}` || hits.Load() != 1 {
					t.Fatalf("rootFirst=%v: retry = %d %s, hits=%d", rootFirst, res.Code, res.Body, hits.Load())
				}
			}
		})
	}
}

func TestIdempotencyOwnerRouteConflictsAndIsolation(t *testing.T) {
	s, _ := newIdemTestServer(t, "")
	var hits atomic.Int32
	chain := s.withIdempotency(countingJSONHandler(&hits))
	send := func(path, body, scope string) *httptest.ResponseRecorder {
		res := httptest.NewRecorder()
		chain.ServeHTTP(res, idemRequest("POST", path, body, "same", scope))
		return res
	}
	const canonical = capri.HostGoalSetPath + "?x=1"
	for _, scope := range []string{idemScopeDirect, "guest:g1", "guest:g2", "user:u1"} {
		if res := send(canonical, `{}`, scope); res.Code != 200 || res.Header().Get(idemHeaderReplay) != "" {
			t.Fatalf("unexpected replay in %s: %d %s", scope, res.Code, res.Body)
		}
		if res := send(canonical, `{}`, scope); res.Code != 200 || res.Header().Get(idemHeaderReplay) != "true" {
			t.Fatalf("retry in %s: %d %s", scope, res.Code, res.Body)
		}
	}
	for _, tc := range []struct{ path, body string }{
		{canonical, `{"x":1}`}, {capri.HostGoalSetPath + "?x=2", `{}`}, {capri.HostGoalSetPath + "?x=%31", `{}`},
		{capri.HostGoalClearPath + "?x=1", `{}`}, {"/api/extensions/other/set?x=1", `{}`},
	} {
		if res := send(tc.path, tc.body, "root"); res.Code != http.StatusConflict || idemCodeOf(t, res) != idemCodeConflict {
			t.Fatalf("%+v: got %d %s", tc, res.Code, res.Body)
		}
	}
	if hits.Load() != 4 {
		t.Fatalf("handler ran %d times, want once per identity", hits.Load())
	}
}
