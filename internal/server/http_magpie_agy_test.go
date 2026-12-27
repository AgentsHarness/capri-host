package server

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

const sampleAGYUsageJSON = `{"status":"SUCCESS","command":{"name":"usage","data":{"groups":[{"name":"Gemini Models","buckets":[{"id":"gemini-weekly","name":"Weekly Limit Remaining","window":"weekly","remaining_fraction":0.94,"reset_time":"2026-12-29T14:28:43Z"},{"id":"gemini-5h","name":"Five Hour Limit Remaining","window":"5h","remaining_fraction":0.8875,"reset_time":"2026-12-25T07:57:33Z"}]},{"name":"Claude and GPT models","buckets":[{"id":"3p-5h","name":"Five Hour Limit Remaining","window":"5h","remaining_fraction":1.2,"reset_time":"2026-12-25T11:56:30Z"},{"id":"3p-custom","name":"Extra Window","window":"custom"}]}]}}}`

func TestParseAGYQuota(t *testing.T) {
	now := time.Date(2026, 12, 25, 7, 0, 0, 0, time.UTC)
	quota, err := parseAGYQuota([]byte(sampleAGYUsageJSON), now)
	if err != nil {
		t.Fatalf("parseAGYQuota: %v", err)
	}
	if quota.Provider != "agy" || quota.Name != "Antigravity" || quota.ReadAt != "2026-12-25T07:00:00Z" {
		t.Fatalf("unexpected metadata: %+v", quota)
	}
	if len(quota.Windows) != 4 {
		t.Fatalf("expected 4 windows, got %d: %+v", len(quota.Windows), quota.Windows)
	}
	w0 := quota.Windows[0]
	if w0.Name != "Gemini Models · 5 小时" || w0.Remaining == nil || math.Abs(*w0.Remaining-88.75) > 1e-6 || w0.Used == nil || math.Abs(*w0.Used-11.25) > 1e-6 || w0.ResetsAt != "2026-12-25T07:57:33Z" {
		t.Fatalf("unexpected w0: %+v", w0)
	}
	if quota.Windows[1].Name != "Gemini Models · 7 天" {
		t.Fatalf("unexpected w1: %+v", quota.Windows[1])
	}
	if quota.Windows[2].Remaining == nil || *quota.Windows[2].Remaining != 100 || quota.Windows[2].Used == nil || *quota.Windows[2].Used != 0 {
		t.Fatalf("expected clamped remaining 100: %+v", quota.Windows[2])
	}
	if quota.Windows[3].Name != "Claude and GPT models · Extra Window" || quota.Windows[3].Remaining != nil || quota.Windows[3].Used != nil {
		t.Fatalf("unexpected custom/missing-fraction window: %+v", quota.Windows[3])
	}
	for _, bad := range []string{
		`{}`,
		`{"status":"ERROR","command":{"name":"usage","data":{"groups":[]}}}`,
		`{"status":"SUCCESS","command":{"name":"models","data":{"groups":[]}}}`,
		`{"status":"SUCCESS","command":{"name":"usage","data":{"groups":[]}}}`,
	} {
		if _, err := parseAGYQuota([]byte(bad), now); err == nil {
			t.Fatalf("expected error for %s", bad)
		}
	}
}

func TestAGYQuotaCache(t *testing.T) {
	var calls atomic.Int32
	var fail atomic.Bool
	cache := &agyQuotaCache{
		fetch: func(ctx context.Context, bin string, env []string) (*capri.MagpieQuota, error) {
			calls.Add(1)
			if fail.Load() {
				return nil, errors.New("network")
			}
			return parseAGYQuota([]byte(sampleAGYUsageJSON), time.Now())
		},
	}

	got := cache.get(t.Context(), "/fake/agy", nil)
	if got == nil || got.Unavailable || len(got.Windows) != 4 || calls.Load() != 1 {
		t.Fatalf("cold fetch: %+v calls=%d", got, calls.Load())
	}
	// Second call hits fresh cache without refetching.
	got2 := cache.get(t.Context(), "/fake/agy", nil)
	if got2 != got || calls.Load() != 1 {
		t.Fatalf("expected cache hit: calls=%d", calls.Load())
	}

	// Expire cache and simulate a transient failure: keep last valid snapshot.
	cache.mu.Lock()
	cache.fetched = time.Now().Add(-agyQuotaTTL - time.Second)
	cache.mu.Unlock()
	fail.Store(true)

	stale := cache.get(t.Context(), "/fake/agy", nil)
	if stale == nil || stale.Unavailable || stale != got {
		t.Fatalf("expected stale good quota immediately: %+v", stale)
	}
	// Wait for background refresh to complete.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		cache.mu.Lock()
		done := cache.inflight == nil && !cache.failedAt.IsZero()
		cache.mu.Unlock()
		if done {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if calls.Load() != 2 {
		t.Fatalf("expected background refresh call: calls=%d", calls.Load())
	}
	// During failure backoff, previous good quota stays intact without retrying.
	still := cache.get(t.Context(), "/fake/agy", nil)
	if still == nil || still.Unavailable || !still.Stale || still.ReadAt != got.ReadAt || got.Stale || calls.Load() != 2 {
		t.Fatalf("expected cached good quota during backoff: %+v calls=%d", still, calls.Load())
	}

	// Cold failure produces an unavailable entry.
	coldFail := &agyQuotaCache{
		fetch: func(ctx context.Context, bin string, env []string) (*capri.MagpieQuota, error) {
			return nil, errors.New("offline")
		},
	}
	unavail := coldFail.get(t.Context(), "/fake/agy", nil)
	if unavail == nil || unavail.Provider != "agy" || !unavail.Unavailable {
		t.Fatalf("expected unavailable quota on cold failure: %+v", unavail)
	}
}

func TestMagpieUsageAppendsAGYQuota(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell script fixture")
	}
	dir := t.TempDir()
	bin := filepath.Join(dir, "agy")
	script := "#!/bin/sh\nif [ \"$1\" = \"usage\" ] && [ \"$2\" = \"--json\" ]; then\n  printf '%s\\n' '" + sampleAGYUsageJSON + "'\n  exit 0\nfi\nexit 1\n"
	if err := os.WriteFile(bin, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	var magpieStatus atomic.Int32
	magpieStatus.Store(200)
	gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if magpieStatus.Load() != 200 {
			w.WriteHeader(int(magpieStatus.Load()))
			return
		}
		switch r.URL.RequestURI() {
		case "/v1/magpie/quotas":
			io.WriteString(w, `{"data":[{"provider":"codex","name":"ChatGPT","windows":[{"remaining":100,"used":0,"name":"5 hours"}]}]}`)
		case "/v1/magpie/usage?period=today":
			io.WriteString(w, `{"period":"today","calls":1}`)
		default:
			w.WriteHeader(404)
		}
	}))
	defer gateway.Close()
	t.Setenv("CAPRI_MAGPIE_URL", gateway.URL+"/v1")

	s := newTokenServer(t, "capri-access")
	s.cfg.HostID = "h"
	s.cfg.AGYBin = bin

	rec := request(t, s, "GET", capri.MagpieUsagePath+"?period=today", "Bearer capri-access", "")
	if rec.Code != 200 {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body)
	}
	var snap capri.MagpieSnapshot
	if err := json.Unmarshal(rec.Body.Bytes(), &snap); err != nil {
		t.Fatal(err)
	}
	if len(snap.Quotas) != 2 || snap.Quotas[0].Provider != "codex" || snap.Quotas[1].Provider != "agy" || len(snap.Quotas[1].Windows) != 4 {
		t.Fatalf("unexpected quotas: %+v", snap.Quotas)
	}

	// Even when Magpie is down, cached AGY quota still returns 200 with errors preserved.
	magpieStatus.Store(500)
	rec2 := request(t, s, "GET", capri.MagpieUsagePath+"?period=today", "Bearer capri-access", "")
	if rec2.Code != 200 {
		t.Fatalf("expected 200 with agy quota when magpie fails: status=%d body=%s", rec2.Code, rec2.Body)
	}
	var partial capri.MagpieSnapshot
	if err := json.Unmarshal(rec2.Body.Bytes(), &partial); err != nil {
		t.Fatal(err)
	}
	if len(partial.Quotas) != 1 || partial.Quotas[0].Provider != "agy" || partial.QuotaError == "" || partial.UsageError == "" {
		t.Fatalf("unexpected partial snapshot: %+v", partial)
	}
}
