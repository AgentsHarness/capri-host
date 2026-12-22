package hub

import (
	"context"
	"encoding/json"
	"log"
	"maps"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-hub/wire"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// ── event forwarding (bridge → uplink log) ────────────────────────────

// forwardLoop batches bridge events into the uplink log. The log is per
// process, not per session, so a disconnect never loses transcript: the next
// handshake replays from the hub's watermark.
func (c *Client) forwardLoop(ctx context.Context, bridge bridgeSource) {
	ch, unsub := bridge.Subscribe()
	defer unsub()
	const batchSize = 32
	const maxDelay = 50 * time.Millisecond
	batch := make([]capri.Event, 0, batchSize)
	start := time.Now()
	timer := time.NewTimer(maxDelay)
	timer.Stop()
	defer timer.Stop()
	flush := func() {
		// Keep each bus seq intact for dual-path deduplication. Filter at
		// flush time so a change of audience applies to the whole batch.
		var overflow error
		for _, ev := range batch {
			if err := c.logEvent(ev); err != nil {
				// The critical tail no longer fits. Keep logging the rest of
				// the batch — abandoning it would drop a turn terminal that
				// lands behind the overflow point, and the next append would
				// replace its seq with a silent placeholder — then end the
				// session so the hub replays after the reconnect.
				if overflow == nil {
					overflow = err
				}
			}
		}
		clear(batch)
		batch = batch[:0]
		if overflow != nil && c.endSession(wire.CloseOverflow, overflow) {
			log.Printf("[hub-client] %v", overflow)
		}
		c.signal()
	}
	for {
		select {
		case <-ctx.Done():
			return
		case ev, ok := <-ch:
			if !ok {
				flush()
				return
			}
			// Host registry fields only change on these transitions —
			// mirror them to the hub right away (a heartbeat) instead of
			// waiting for the next keepalive. client_request_resolved is here
			// for the DECREASE: pendingCount only drops when a request is
			// answered or times out.
			switch t, _ := ev["type"].(string); t {
			case "busy", "sessions_changed", "client_request", "client_request_resolved", "error":
				c.notifyStatus()
			}
			if len(batch) == 0 {
				// Preserve the batching cadence without waking up when idle.
				timer.Reset(maxDelay - time.Since(start)%maxDelay)
			}
			batch = append(batch, ev)
			if len(batch) == batchSize {
				timer.Stop()
				flush()
			}
		case <-timer.C:
			flush()
		}
	}
}

func (c *Client) logEvent(ev capri.Event) error {
	// The event bus stamps uint64. Avoid decoding the entire JSON event a
	// second time just to extract its sequence number.
	seq, ok := ev["seq"].(uint64)
	if !ok {
		raw, err := json.Marshal(ev["seq"])
		if err != nil || json.Unmarshal(raw, &seq) != nil {
			return nil
		}
	}
	if seq == 0 {
		return nil
	}
	if c.shouldTrim(ev) {
		return c.out.appendEvent(seq, wire.TrimmedEvent(eventSessionID(ev), seq))
	}
	// Local SSE subscribers share the event map. Copy only when stripping
	// a legacy fullUpdate, and never mutate a shared event in place.
	if _, found := ev["fullUpdate"]; found {
		ev = maps.Clone(ev)
		delete(ev, "fullUpdate")
	}
	raw, err := json.Marshal(ev)
	if err != nil {
		return nil
	}
	return c.out.appendEvent(seq, raw)
}

// ── local HTTP surface ────────────────────────────────────────────────

// listenPort returns the local HTTP port advertised to the hub: Config.Port
// when set, else the port parsed from LocalBase (http://127.0.0.1:8765).
func (c *Client) listenPort() int {
	if c.cfg.Port > 0 && c.cfg.Port <= 65535 {
		return c.cfg.Port
	}
	if c.cfg.LocalBase == "" {
		return 0
	}
	u, err := url.Parse(c.cfg.LocalBase)
	if err != nil {
		return 0
	}
	p := u.Port()
	if p == "" {
		return 0
	}
	n, err := strconv.Atoi(p)
	if err != nil || n <= 0 || n > 65535 {
		return 0
	}
	return n
}

func (c *Client) wsURL() string {
	u := strings.TrimRight(c.cfg.URL, "/")
	switch {
	case strings.HasPrefix(u, "https://"):
		u = "wss://" + strings.TrimPrefix(u, "https://")
	case strings.HasPrefix(u, "http://"):
		u = "ws://" + strings.TrimPrefix(u, "http://")
	case strings.HasPrefix(u, "wss://") || strings.HasPrefix(u, "ws://"):
		// already ws
	default:
		u = "ws://" + u
	}
	return u + "/ws/host"
}
