package server

import (
	"crypto/sha256"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"

	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func TestIdempotencyOwnerRouteAliases(t *testing.T) {
	paths := capri.ExtensionPaths()
	for _, path := range []string{
		capri.ExtensionPrefix + "other/action", capri.QueueEditPath, capri.RespondPath, "/api/permission-response",
	} {
		paths[path] = path
	}
	for old, canonical := range paths {
		t.Run(old, func(t *testing.T) {
			for _, rootFirst := range []bool{false, true} {
				s, _ := newIdemTestServer(t, "")
				var hits atomic.Int32
				chain := s.withIdempotency(countingJSONHandler(&hits))
				const query = "?id=x%2Fy&mode=1"
				direct := idemRequest("POST", old+query, `{ "text": "<a>" }`, "same", "")
				root := idemRequest("POST", canonical+query, `{"text":"\u003ca\u003e"}`, "same", "root")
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
	const old = "/api/goal/set?x=1"
	const canonical = "/api/host/goal/set?x=1"
	for _, scope := range []string{idemScopeDirect, "guest:g1", "guest:g2", "user:u1"} {
		if res := send(old, `{}`, scope); res.Code != 200 || res.Header().Get(idemHeaderReplay) != "" {
			t.Fatalf("unexpected replay in %s: %d %s", scope, res.Code, res.Body)
		}
		if res := send(canonical, `{}`, scope); res.Code != 200 || res.Header().Get(idemHeaderReplay) != "true" {
			t.Fatalf("alias retry in %s: %d %s", scope, res.Code, res.Body)
		}
	}
	for _, tc := range []struct{ path, body string }{
		{canonical, `{"x":1}`}, {"/api/host/goal/set?x=2", `{}`}, {"/api/host/goal/set?x=%31", `{}`},
		{"/api/goal/clear?x=1", `{}`}, {"/api/extensions/other/set?x=1", `{}`},
	} {
		if res := send(tc.path, tc.body, "root"); res.Code != http.StatusConflict || idemCodeOf(t, res) != idemCodeConflict {
			t.Fatalf("%+v: got %d %s", tc, res.Code, res.Body)
		}
	}
	if hits.Load() != 4 {
		t.Fatalf("handler ran %d times, want once per identity", hits.Load())
	}
}

func TestIdempotencyLegacyDirectJournal(t *testing.T) {
	path := filepath.Join(t.TempDir(), "idem.jsonl")
	_, store := newIdemTestServer(t, path)
	const body = `{ "text": "<a>" }`
	// Pre-v10 direct writes used the literal request URI and raw JSON.
	fp := fmt.Sprintf("%x", sha256.Sum256([]byte("POST\n/api/goal/set?x=1\n"+body)))
	first := store.begin("h1", idemScopeDirect, "old", fp)
	if first.lookup != idemOwner {
		t.Fatalf("seed journal: %v", first.lookup)
	}
	store.finish(first.entry, 200, []byte(`{"saved":true}`), "application/json", true)
	store.close()
	s, _ := newIdemTestServer(t, path)
	var hits atomic.Int32
	chain := s.withIdempotency(countingJSONHandler(&hits))
	const target = "/api/host/goal/set?x=1"
	res := httptest.NewRecorder()
	chain.ServeHTTP(res, idemRequest("POST", target, body, "old", ""))
	if res.Code != 200 || res.Header().Get(idemHeaderReplay) != "true" || res.Body.String() != `{"saved":true}` {
		t.Fatalf("journal replay = %d %s", res.Code, res.Body)
	}
	res = httptest.NewRecorder()
	chain.ServeHTTP(res, idemRequest("POST", target, `{ "text": "<b>" }`, "old", "root"))
	if res.Code != http.StatusConflict || idemCodeOf(t, res) != idemCodeConflict || hits.Load() != 0 {
		t.Fatalf("journal conflict = %d %s, hits=%d", res.Code, res.Body, hits.Load())
	}
}
