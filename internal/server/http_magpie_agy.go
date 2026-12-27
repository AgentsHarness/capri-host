package server

import (
	"context"
	"encoding/json"
	"math"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

const (
	agyQuotaTTL        = 2 * time.Minute
	agyQuotaRetryAfter = 30 * time.Second
	agyQuotaWait       = 8 * time.Second
	agyQuotaTimeout    = 20 * time.Second
)

// agyQuotaCache caches `agy usage --json` output per Host server. The CLI call
// typically takes ~10s, which exceeds the frontend panel timeout and should not
// repeat on every period switch.
type agyQuotaCache struct {
	mu       sync.Mutex
	bin      string
	quota    *capri.MagpieQuota
	fetched  time.Time
	failedAt time.Time
	inflight chan struct{}
	fetch    func(ctx context.Context, bin string, env []string) (*capri.MagpieQuota, error)
}

// snapshot never waits for the CLI. A read only observes existing work, even
// after a failed refresh or when the previous snapshot has expired.
func (c *agyQuotaCache) snapshot(bin string, env []string, mode capri.MagpieMode) (*capri.MagpieQuota, <-chan struct{}) {
	if bin == "" {
		return nil, nil
	}
	now := time.Now()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.bin != bin {
		c.bin = bin
		c.quota = nil
		c.fetched = time.Time{}
		c.failedAt = time.Time{}
		c.inflight = nil
	}
	cached := c.quota
	hasGood := cached != nil && !cached.Unavailable
	fresh := hasGood && now.Sub(c.fetched) < agyQuotaTTL
	backingOff := !c.failedAt.IsZero() && now.Sub(c.failedAt) < agyQuotaRetryAfter
	if mode == capri.MagpieRead || c.inflight != nil || (mode != capri.MagpieRefresh && (fresh || backingOff)) {
		return cached, c.inflight
	}
	c.inflight = make(chan struct{})
	fetch := c.fetch
	if fetch == nil {
		fetch = fetchAGYQuota
	}
	go c.runRefresh(bin, env, c.inflight, fetch)
	return cached, c.inflight
}

// Preserve the bounded cold wait for clients that expect a single response.
func (c *agyQuotaCache) get(ctx context.Context, bin string, env []string) *capri.MagpieQuota {
	cached, wait := c.snapshot(bin, env, capri.MagpieOpen)
	if wait == nil || (cached != nil && !cached.Unavailable) {
		return cached
	}

	timer := time.NewTimer(agyQuotaWait)
	defer timer.Stop()
	select {
	case <-wait:
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.bin != bin {
			return nil
		}
		return c.quota
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return nil
	}
}

func (c *agyQuotaCache) runRefresh(
	bin string,
	env []string,
	done chan struct{},
	fetch func(ctx context.Context, bin string, env []string) (*capri.MagpieQuota, error),
) {
	ctx, cancel := context.WithTimeout(context.Background(), agyQuotaTimeout)
	defer cancel()
	quota, err := fetch(ctx, bin, env)
	now := time.Now()

	c.mu.Lock()
	defer c.mu.Unlock()
	defer close(done)
	if c.inflight != done {
		return
	}
	c.inflight = nil
	if err != nil || quota == nil {
		c.failedAt = now
		// Keep the last valid snapshot instead of overwriting it on transient errors.
		if c.quota == nil {
			c.quota = &capri.MagpieQuota{
				Provider:    "agy",
				Name:        "Antigravity",
				Unavailable: true,
				ReadAt:      now.UTC().Format(time.RFC3339),
			}
		} else if !c.quota.Unavailable {
			previous := *c.quota
			previous.Stale = true
			c.quota = &previous
		}
		return
	}
	c.quota = quota
	c.fetched = now
	c.failedAt = time.Time{}
}

func fetchAGYQuota(ctx context.Context, bin string, env []string) (*capri.MagpieQuota, error) {
	dir, _ := os.UserHomeDir()
	out, err := stdio.RunCommand(ctx, bin, stdio.WithBinPath(bin, env), dir, "usage", "--json")
	if err != nil {
		return nil, err
	}
	var raw []byte
	switch v := out.(type) {
	case string:
		raw = []byte(v)
	default:
		raw, err = json.Marshal(v)
		if err != nil {
			return nil, err
		}
	}
	return parseAGYQuota(raw, time.Now())
}

type agyUsageBucket struct {
	ID                string   `json:"id"`
	Name              string   `json:"name"`
	Window            string   `json:"window"`
	RemainingFraction *float64 `json:"remaining_fraction"`
	ResetTime         string   `json:"reset_time"`
}

type agyUsageReply struct {
	Status  string `json:"status"`
	Command struct {
		Name string `json:"name"`
		Data struct {
			Groups []struct {
				Name    string           `json:"name"`
				Buckets []agyUsageBucket `json:"buckets"`
			} `json:"groups"`
		} `json:"data"`
	} `json:"command"`
}

func parseAGYQuota(raw []byte, now time.Time) (*capri.MagpieQuota, error) {
	var reply agyUsageReply
	if err := json.Unmarshal(raw, &reply); err != nil {
		return nil, err
	}
	if reply.Status != "SUCCESS" || reply.Command.Name != "usage" {
		return nil, os.ErrInvalid
	}
	var windows []capri.MagpieWindow
	for _, group := range reply.Command.Data.Groups {
		groupName := strings.TrimSpace(group.Name)
		buckets := slices.Clone(group.Buckets)
		slices.SortStableFunc(buckets, func(a, b agyUsageBucket) int {
			return agyWindowRank(a.Window) - agyWindowRank(b.Window)
		})
		for _, bucket := range buckets {
			label := agyWindowLabel(bucket.Window, bucket.Name, bucket.ID)
			if label == "" {
				continue
			}
			if groupName != "" {
				label = groupName + " · " + label
			}
			w := capri.MagpieWindow{
				Name:     label,
				ResetsAt: strings.TrimSpace(bucket.ResetTime),
			}
			if bucket.RemainingFraction != nil {
				frac := *bucket.RemainingFraction
				if !math.IsNaN(frac) && !math.IsInf(frac, 0) {
					rem := max(0, min(100, frac*100))
					used := 100 - rem
					w.Remaining = &rem
					w.Used = &used
				}
			}
			windows = append(windows, w)
		}
	}
	if len(windows) == 0 {
		return nil, os.ErrInvalid
	}
	return &capri.MagpieQuota{
		Provider: "agy",
		Name:     "Antigravity",
		Windows:  windows,
		ReadAt:   now.UTC().Format(time.RFC3339),
	}, nil
}

func agyWindowRank(window string) int {
	switch strings.ToLower(strings.TrimSpace(window)) {
	case "5h":
		return 0
	case "weekly":
		return 1
	default:
		return 2
	}
}

func agyWindowLabel(window, name, id string) string {
	switch strings.ToLower(strings.TrimSpace(window)) {
	case "5h":
		return "5 小时"
	case "weekly":
		return "7 天"
	}
	if s := strings.TrimSpace(name); s != "" {
		return s
	}
	if s := strings.TrimSpace(window); s != "" {
		return s
	}
	return strings.TrimSpace(id)
}
