package hub

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"sync"
	"sync/atomic"

	"github.com/AgentsHarness/capri-hub/wire"
)

// writer is the session's single uplink goroutine. It owns every byte the
// session writes after the handshake — heartbeats, relay frames and the
// reliable events log — so the session loop never blocks on a socket write: a
// 32MiB frame cannot delay an ack or a heartbeat.
//
// Work is picked by priority: a pending control frame (hb) first, then a
// retransmit request, then relay and events alternating so neither starves. A
// control frame is also written between two fragments of an open logical
// frame, which is what keeps liveness responsive while a big frame drains.
type writer struct {
	s  *session
	tr Transport

	deflate atomic.Bool
	// ready gates every data plane until hello_ack was adopted: only the
	// handshake itself may reach the hub before that.
	ready atomic.Bool
	// busy is true while a logical frame is being written. The session skips
	// its RTO while it is set: a retransmit would queue behind the very write
	// the timer is meant to repair.
	busy atomic.Bool
	// sent is how far the uplink log has been handed to this transport. It
	// moves only after a complete logical frame reached the transport.
	sent    atomic.Uint64
	frameID atomic.Uint32
	failed  atomic.Bool

	wake chan struct{}
	// progress is signalled after a complete events frame was written; the
	// session checks the ack deadline on it.
	progress chan struct{}
	// done closes when run returned, so the session can wait for the writer
	// before the next session starts touching the shared answer log.
	done chan struct{}
	// WebSocket response repair. QUIC has its own relay lane.
	repair atomic.Bool

	ctrlMu sync.Mutex
	ctrl   []byte
	probes [][]byte

	// relayTurn alternates relay answers with events so neither starves. It is
	// only used on the synchronous (WebSocket) relay path.
	relayTurn bool
	// relay is the asynchronous relay lane, set when the transport has its own
	// relay plane (QUIC request streams). Relay chunk writes then run off this
	// goroutine, so a 256KiB chunk can never delay hb, probes or events.
	relay *relayLane
}

func newWriter(s *session, tr Transport) *writer {
	w := &writer{
		s:        s,
		tr:       tr,
		wake:     make(chan struct{}, 1),
		progress: make(chan struct{}, 1),
		done:     make(chan struct{}),
	}
	if rs, ok := tr.(relaySender); ok {
		w.relay = newRelayLane(w, rs)
	}
	return w
}

// run drains queued work and parks until the session signals more. It stops at
// the first step after the session ended, so a dying writer cannot keep
// advancing the shared answer log while the replacement session resumes it.
func (w *writer) run() {
	defer close(w.done)
	for {
		select {
		case <-w.s.ctx.Done():
			return
		case <-w.s.stopCh:
			return
		default:
		}
		if w.failed.Load() {
			return
		}
		if w.step() {
			continue
		}
		select {
		case <-w.s.ctx.Done():
			return
		case <-w.s.stopCh:
			return
		case <-w.wake:
		}
	}
}

// step does one unit of work and reports whether it did any, so a backlog
// drains without waiting for a wakeup.
func (w *writer) step() bool {
	if !w.ready.Load() {
		return false
	}
	if w.flushControl() {
		return true
	}
	if w.relay != nil {
		return w.eventsPending() && w.sendEvents()
	}
	out := w.s.c.relayOutbox
	if w.repair.Swap(false) {
		if r, ok := out.reserveRepair(); ok {
			return w.sendRelay(r)
		}
	}
	if !w.relayTurn && w.eventsPending() {
		w.relayTurn = true
		return w.sendEvents()
	}
	if r, ok := out.reserveNext(); ok {
		return w.sendRelay(r)
	}
	return w.eventsPending() && w.sendEvents()
}

func (w *writer) eventsPending() bool {
	if w.s.up.isPaused() {
		return false
	}
	return w.sent.Load() < w.s.up.next()
}

// sendEvents writes the next contiguous run above the sent watermark as one
// events frame.
func (w *writer) sendEvents() bool {
	entries := w.s.up.entriesAfter(w.sent.Load())
	if len(entries) == 0 {
		return false
	}
	payload, _, last, err := w.buildEvents(entries)
	if err != nil {
		w.fail(wire.CloseUnreadable, err)
		return true
	}
	if err := w.writeFrame(payload); err != nil {
		log.Printf("[hub-client] 上行写入失败: %v", err)
		w.fail(reasonOfError(err), err)
		return true
	}
	w.sent.Store(last)
	select {
	case w.progress <- struct{}{}:
	default:
	}
	return true
}

// WebSocket multiplexes relay chunks on the same stream as events.
func (w *writer) sendRelay(r relaySend) bool {
	w.relayTurn = false
	out := w.s.c.relayOutbox
	if err := w.writeFrame(r.payload); err != nil {
		out.releaseSend(r.reqID, r.seq)
		w.fail(reasonOfError(err), err)
		return true
	}
	out.completeSend(r.reqID, r.seq)
	return true
}

// writeFrame sends one complete logical frame: text when it is small and
// uncompressed, otherwise transport units. A frame that compressed on its own
// still travels as a unit so the receiver can tell it from a text JSON frame,
// and a unit-bearing frame is split so a control frame can interleave.
func (w *writer) writeFrame(payload []byte) error {
	w.busy.Store(true)
	defer w.busy.Store(false)

	compressed := false
	if w.deflate.Load() {
		if zp, ok := deflatePayload(payload); ok {
			payload, compressed = zp, true
		}
	}
	if !compressed && len(payload) <= wire.UnitSize {
		return w.tr.Send(payload)
	}
	units, err := wire.SplitFrame(payload, compressed, w.frameID.Add(1), wire.UnitSize)
	if err != nil {
		return err
	}
	for i, unit := range units {
		if i > 0 {
			// A complete unit passes straight through on the receiving side,
			// so a heartbeat overtakes the rest of the frame.
			w.flushControl()
		}
		if err := w.tr.SendFragment(unit); err != nil {
			return err
		}
	}
	return nil
}

// buildEvents packs a contiguous prefix of entries into one frame under the
// hub's maxFrame and reports how many entries it consumed. The frame's seq is
// its first event, so the hub accepts the run one event at a time and its
// watermark keeps per-event meaning.
func (w *writer) buildEvents(entries []wire.Entry) ([]byte, int, uint64, error) {
	limit := w.s.up.frameLimit()
	raws := make([]json.RawMessage, 0, len(entries))
	size := 64
	var last uint64
	for _, e := range entries {
		if len(raws) > 0 && size+len(e.Payload)+1 > limit {
			break
		}
		raws = append(raws, e.Payload)
		size += len(e.Payload) + 1
		last = e.Seq
	}
	if len(raws) == 0 {
		return nil, 0, 0, errors.New("events frame would be empty")
	}
	f := wire.Frame{
		V:      wire.ProtocolVersion,
		Type:   wire.TypeEvents,
		Seq:    entries[0].Seq,
		Ack:    w.s.downAck.Load(),
		Events: raws,
	}
	payload, err := wire.Encode(f)
	if err != nil {
		return nil, 0, 0, err
	}
	if len(payload) > limit {
		// A single event that does not fit must have been clamped by the
		// outbox; anything else here is a bug worth failing loudly on.
		return nil, 0, 0, fmt.Errorf("events frame %d bytes over maxFrame %d", len(payload), limit)
	}
	return payload, len(raws), last, nil
}

// flushControl writes the latest pending control frame, if any. It is called
// both by the step loop and between fragments, and never blocks on anything
// but the transport's own write.
func (w *writer) flushControl() bool {
	w.ctrlMu.Lock()
	var payload []byte
	if len(w.probes) > 0 {
		payload = w.probes[0]
		w.probes = w.probes[1:]
	} else {
		payload = w.ctrl
		w.ctrl = nil
	}
	w.ctrlMu.Unlock()
	if payload == nil {
		return false
	}
	if err := w.tr.Send(payload); err != nil {
		log.Printf("[hub-client] 心跳写入失败: %v", err)
		w.fail(reasonOfError(err), err)
	}
	return true
}

// postControl queues a control frame. Latest wins: an hb is a snapshot, so an
// older queued one carries nothing a newer one does not.
func (w *writer) postControl(payload []byte) {
	w.ctrlMu.Lock()
	w.ctrl = payload
	w.ctrlMu.Unlock()
	w.pump()
}

// Probes and their echoes carry a specific nonce and cannot coalesce.
func (w *writer) postProbe(payload []byte) {
	w.ctrlMu.Lock()
	if len(w.probes) >= 16 {
		w.ctrlMu.Unlock()
		w.fail(wire.CloseOverflow, fmt.Errorf("probe queue full"))
		return
	}
	w.probes = append(w.probes, payload)
	w.ctrlMu.Unlock()
	w.pump()
}

// pump wakes the writer after new work was queued, and the relay lane when
// this transport writes relay chunks off the writer.
func (w *writer) pump() {
	select {
	case w.wake <- struct{}{}:
	default:
	}
	if w.relay != nil {
		w.relay.kick()
	}
}

func (w *writer) requestRelayRepair() {
	if w.relay != nil {
		w.relay.requestRepair()
		return
	}
	w.repair.Store(true)
	w.pump()
}

func (w *writer) setDeflate(v bool) { w.deflate.Store(v) }

// Busy reports whether a logical frame — or, on a transport with a relay
// plane, a relay chunk — is currently being written. The session skips the RTO
// while it is set: an active write does not need (and would be duplicated by)
// a retransmit.
func (w *writer) Busy() bool {
	if w.busy.Load() {
		return true
	}
	return w.relay != nil && w.relay.writing.Load()
}

func (w *writer) sentThrough() uint64 { return w.sent.Load() }

// setSent seeds the watermark before the writer starts (hello_ack adoption).
func (w *writer) setSent(n uint64) { w.sent.Store(n) }

// raiseSent keeps the watermark at or above n when the hub acks past what was
// marked sent (an ack can only cover frames already written, but reconciling
// here keeps a stale watermark from resending them).
func (w *writer) raiseSent(n uint64) {
	for {
		cur := w.sent.Load()
		if n <= cur || w.sent.CompareAndSwap(cur, n) {
			return
		}
	}
}

// fail records the write error and ends the session once.
func (w *writer) fail(reason wire.CloseReason, err error) {
	if w.failed.Swap(true) {
		return
	}
	w.s.stop(reason, err)
}
