package server

import (
	"bytes"
	"log"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestRequestCountsGroupHandlerExecutions(t *testing.T) {
	s := newTokenServer(t, testToken)
	const path = "/api/session-state"
	send := func(body, key, relayID string) {
		t.Helper()
		req := idemRequest("POST", "http://127.0.0.1"+path+"?q=private-query", body, key, "")
		req.Header.Set("Authorization", "Bearer "+testToken)
		req.Header.Set("X-Capri-Request-ID", relayID)
		s.Handler().ServeHTTP(httptest.NewRecorder(), req)
	}
	send(`{}`, "one", "")
	send(`{}`, "one", "") // replay
	send(`{}`, "", "relay-1")
	send(`{}`, "", "relay-2")
	send(`{"sessionId":"private-id"}`, "", "")
	request(t, s, "POST", path, "", "") // rejected before dispatch
	request(t, s, "POST", "/api/private-path", "Bearer "+testToken, "")
	getJSON(t, s, "/") // SPA

	var output bytes.Buffer
	logger := log.New(&output, "", 0)
	s.flushRequestCounts(logger)
	s.flushRequestCounts(logger) // completed windows must not be counted again

	lines := output.String()
	if strings.Count(lines, "[api-count]") != 3 || strings.Contains(lines, "private-") {
		t.Fatalf("unexpected route summary: %s", lines)
	}
	for _, want := range []string{
		`route="POST /api/session-state" status=400 direct=1 relay=2`,
		`route="POST /api/session-state" status=404 direct=1 relay=0`,
		`route="unmatched" status=405 direct=1 relay=0`,
	} {
		if !strings.Contains(lines, want) {
			t.Errorf("missing %s in %s", want, lines)
		}
	}
}
