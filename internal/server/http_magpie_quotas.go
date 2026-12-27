package server

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"time"

	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type magpieAccount struct {
	user  string
	quota capri.MagpieQuota
}

// Magpie can return a subscription snapshot taken before it started its
// background update. Compare all reads to the same cutoff so accounts that
// become a minute old during this refresh don't extend it.
func (g magpieGateway) quotas(ctx context.Context, cutoff time.Time) ([]magpieAccount, bool, string) {
	var reply struct {
		Data []struct {
			capri.MagpieQuota
			User, Kind string
			Error      json.RawMessage
		}
	}
	if message := g.get(ctx, "/v1/magpie/quotas", &reply); message != "" {
		return nil, false, message
	}
	if reply.Data == nil {
		return nil, false, "Magpie 额度数据缺失"
	}
	rows := make([]magpieAccount, 0, len(reply.Data))
	stale := false
	for _, row := range reply.Data {
		if row.Provider == "" {
			continue
		}
		quota := row.MagpieQuota
		quota.Usage = nil
		if quota.Alias == "" && row.User != "" {
			name, _, _ := strings.Cut(row.User, "@")
			if chars := []rune(name); len(chars) > 1 {
				quota.Alias = string(chars[0]) + "…" + string(chars[len(chars)-1])
			}
		}
		quota.Unavailable = len(row.Error) > 0 && string(row.Error) != "null" && string(row.Error) != `""`
		subscription := row.Kind == "subscription" || (row.Kind == "" && row.Balance == "")
		at, err := time.Parse(time.RFC3339Nano, quota.ReadAt)
		quota.Stale = subscription && !quota.Unavailable && err == nil && at.Before(cutoff)
		stale = stale || quota.Stale
		rows = append(rows, magpieAccount{user: row.User, quota: quota})
	}
	return rows, stale, ""
}

// Only one immutable set of account rows per Host. Opening the panel always
// revalidates it. Period switches and follow-up reads only consume it.
type magpieQuotaCache struct {
	mu       sync.Mutex
	gateway  magpieGateway
	rows     []magpieAccount
	message  string
	inflight chan struct{}
}

func (c *magpieQuotaCache) snapshot(g magpieGateway) ([]magpieAccount, string, <-chan struct{}) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.gateway != g {
		return nil, "", nil
	}
	return c.rows, c.message, c.inflight
}

func (c *magpieQuotaCache) start(g magpieGateway) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.gateway != g {
		c.gateway = g
		c.rows = nil
	} else if c.inflight != nil {
		return
	}
	c.message = ""
	c.inflight = make(chan struct{})
	go c.refresh(g, c.inflight)
}

func (c *magpieQuotaCache) refresh(g magpieGateway, done chan struct{}) {
	defer close(done)
	// Shared by concurrent panels and independent of the initiating request.
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cutoff := time.Now().Add(-time.Minute)
	delays := [...]time.Duration{0, time.Second, 2 * time.Second, 4 * time.Second}
	for attempt, delay := range delays {
		if delay > 0 {
			select {
			case <-ctx.Done():
			case <-time.After(delay):
			}
		}
		rows, stale, message := g.quotas(ctx, cutoff)
		c.mu.Lock()
		if c.inflight != done {
			c.mu.Unlock()
			return
		}
		if attempt == 0 || message == "" {
			c.rows = rows
		}
		c.message = message
		if !stale || attempt == len(delays)-1 {
			c.inflight = nil
			c.mu.Unlock()
			return
		}
		c.mu.Unlock()
	}
}
