package server

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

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
	for _, query := range []string{"?period=bad", "?period=7d&period=30d", "?period=%zz", "?mode=other", "?mode=read&mode=refresh"} {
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

func TestMagpieProgressiveUsage(t *testing.T) {
	var quotaCalls, agyCalls atomic.Int32
	allowGateway, allowAGY := make(chan struct{}), make(chan struct{})
	releaseGateway := sync.OnceFunc(func() { close(allowGateway) })
	releaseAGY := sync.OnceFunc(func() { close(allowAGY) })
	gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/magpie/usage":
			period := r.URL.Query().Get("period")
			calls := map[string]int{"today": 3, "7d": 17}[period]
			fmt.Fprintf(w, `{"period":%q,"calls":%d,"accounts":[{"provider":"test","account":"private@example.com","calls":%d}]}`, period, calls, calls)
		case "/v1/magpie/quotas":
			count := quotaCalls.Add(1)
			select {
			case <-allowGateway:
			case <-r.Context().Done():
				return
			}
			at := time.Now()
			if count == 1 {
				at = at.Add(-2 * time.Minute)
			}
			fmt.Fprintf(w, `{"data":[{"provider":"test","user":"private@example.com","kind":"subscription","readAt":%q,"plan":"v%d"}]}`, at.Format(time.RFC3339Nano), count)
		default:
			t.Errorf("unexpected path: %s", r.URL)
		}
	}))
	defer gateway.Close()
	defer releaseGateway()
	defer releaseAGY()
	t.Setenv("CAPRI_MAGPIE_URL", gateway.URL)
	s := newTokenServer(t, "capri-access")
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	s.cfg.AGYBin = bin
	s.agyQuota.fetch = func(ctx context.Context, _ string, _ []string) (*capri.MagpieQuota, error) {
		count := agyCalls.Add(1)
		select {
		case <-allowAGY:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		return &capri.MagpieQuota{Provider: "agy", Plan: fmt.Sprint(count)}, nil
	}

	read := func(query string) capri.MagpieSnapshot {
		t.Helper()
		rec := request(t, s, "GET", capri.MagpieUsagePath+"?"+query, "Bearer capri-access", "")
		var data capri.MagpieSnapshot
		if rec.Code != 200 || strings.Contains(rec.Body.String(), "private") || json.Unmarshal(rec.Body.Bytes(), &data) != nil {
			t.Fatalf("unexpected response: %d %s", rec.Code, rec.Body)
		}
		return data
	}
	wait := func(done <-chan struct{}) {
		t.Helper()
		if done == nil {
			return
		}
		select {
		case <-done:
		case <-time.After(4 * time.Second):
			t.Fatal("refresh did not complete")
		}
	}

	first := read("mode=open")
	if !first.Refreshing || first.Usage == nil || first.Usage.Calls != 3 || len(first.Quotas) != 0 {
		t.Fatalf("expected usage while both quota sources blocked: %+v", first)
	}
	read("mode=refresh")
	source := magpieGateway{base: gateway.URL, token: strings.TrimSpace(os.Getenv("CAPRI_MAGPIE_TOKEN"))}
	_, _, quotaDone := s.magpieQuotas.snapshot(source)
	releaseGateway()
	wait(quotaDone)
	week := read("mode=read&period=7d")
	if !week.Refreshing || len(week.Quotas) != 1 || week.Quotas[0].Plan != "v2" || week.Quotas[0].Usage == nil || week.Quotas[0].Usage.Calls != 17 {
		t.Fatalf("gateway did not pick up refreshed subscription: %+v", week)
	}

	_, agyDone := s.agyQuota.snapshot(bin, nil, capri.MagpieRead)
	releaseAGY()
	wait(agyDone)
	today := read("mode=read")
	if today.Refreshing || len(today.Quotas) != 2 || today.Quotas[1].Plan != "1" || today.Quotas[0].Usage == nil || today.Quotas[0].Usage.Calls != 3 || quotaCalls.Load() != 2 {
		t.Fatalf("expected one AGY run and correct per-period usage: %+v", today)
	}

	read("mode=refresh")
	_, agyDone = s.agyQuota.snapshot(bin, nil, capri.MagpieRead)
	wait(agyDone)
	_, _, quotaDone = s.magpieQuotas.snapshot(source)
	wait(quotaDone)
	refreshed := read("mode=read")
	if refreshed.Refreshing || len(refreshed.Quotas) != 2 || refreshed.Quotas[0].Plan != "v3" || refreshed.Quotas[1].Plan != "2" {
		t.Fatalf("manual refresh did not bypass hot cache: %+v", refreshed)
	}
}
