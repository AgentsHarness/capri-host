package server

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func TestMagpieUsage(t *testing.T) {
	gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" || r.Header.Get("Authorization") != "Bearer gateway-token" {
			t.Errorf("unexpected request authentication")
			w.WriteHeader(401)
			return
		}
		switch r.URL.RequestURI() {
		case "/v1/magpie/quotas":
			io.WriteString(w, `{"data":[{"provider":"example","name":"Example","pin":"private","user":"private@example.com","windows":[{"remaining":0,"used":100,"name":"week"}]},{"provider":"paid","user":"private@example.com","balance":"¥0.00"},{"provider":"expired","error":"private"}]}`)
		case "/v1/magpie/usage?period=7d":
			io.WriteString(w, `{"period":"7d","calls":3,"cache_read":15,"sessionCount":2,"models":[{"model":"test","input":7}],"path":"private","callerKeys":[{"id":"private"}],
              "accounts":[{"provider":"paid","account":"private@example.com","calls":2,"credits":0},
                {"provider":"example","account":"private@example.com","calls":1,"input":45,"id":"private"},
                {"provider":"expired","name":"private","calls":7}]}`)
		case "/v1/magpie/usage?period=today":
			http.Error(w, "private", 500)
		default:
			t.Errorf("unexpected upstream endpoint %s", r.URL)
			w.WriteHeader(404)
		}
	}))
	defer gateway.Close()
	t.Setenv("CAPRI_MAGPIE_URL", gateway.URL+"/v1/")
	t.Setenv("CAPRI_MAGPIE_TOKEN", "gateway-token")
	s := newTokenServer(t, "capri-access")
	s.cfg.HostID = "h"
	if rec := getJSON(t, s, capri.MagpieUsagePath); rec.Code != 401 {
		t.Fatalf("unauthenticated query: %d", rec.Code)
	}
	for _, query := range []string{"?period=bad", "?period=7d&period=30d", "?period=%zz"} {
		if rec := request(t, s, "GET", capri.MagpieUsagePath+query, "Bearer capri-access", ""); rec.Code != 400 {
			t.Fatalf("invalid period %s: %d", query, rec.Code)
		}
	}
	read := func(query string) capri.MagpieSnapshot {
		t.Helper()
		rec := request(t, s, "GET", capri.MagpieUsagePath+query, "Bearer capri-access", "")
		var data capri.MagpieSnapshot
		if rec.Code != 200 || rec.Header().Get("Cache-Control") != "no-store" || strings.Contains(rec.Body.String(), "private") || json.Unmarshal(rec.Body.Bytes(), &data) != nil || data.HostID != "h" {
			t.Fatalf("unexpected response: %d %s", rec.Code, rec.Body)
		}
		return data
	}
	data := read("?period=7d&url=ignored")
	if len(data.Quotas) != 3 || data.Quotas[1].Balance != "¥0.00" || !data.Quotas[2].Unavailable || len(data.Quotas[0].Windows) != 1 || data.Quotas[0].Windows[0].Remaining == nil || *data.Quotas[0].Windows[0].Remaining != 0 || data.Usage == nil || data.Usage.CacheRead != 15 || len(data.Usage.Models) != 1 || data.Usage.Models[0].Input != 7 {
		t.Fatalf("snapshot: %+v", data)
	}
	if data.Usage.SessionCount != 2 || data.Quotas[0].Usage == nil || data.Quotas[0].Usage.Input != 45 ||
		data.Quotas[1].Usage == nil || data.Quotas[1].Usage.Calls != 2 || data.Quotas[1].Usage.Credits == nil || data.Quotas[2].Usage != nil {
		t.Fatalf("per-account usage mixed providers or exposed an unassigned row: %+v", data)
	}
	partial := read("")
	if len(partial.Quotas) != 3 || partial.Usage != nil || partial.UsageError == "" || partial.Quotas[0].Usage != nil {
		t.Fatalf("lost partial results: %+v", partial)
	}
}
