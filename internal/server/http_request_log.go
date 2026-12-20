package server

import (
	"context"
	"errors"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/buildinfo"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type routeResult struct {
	pattern string
	status  int
}

type requestCounts struct {
	direct uint64
	relay  uint64
}

// requestLogWriter captures the HTTP status of one handler call.
// Unwrap keeps http.ResponseController working; Flush keeps SSE-style
// handlers working when they are reached through this wrapper.
type requestLogWriter struct {
	http.ResponseWriter
	status    int
	runtimeID string
	readErr   error
}

func recordRuntimeRead(w http.ResponseWriter, runtimeID string, err error) {
	if rw, ok := w.(*requestLogWriter); ok {
		rw.runtimeID, rw.readErr = runtimeID, err
	}
}

func (w *requestLogWriter) logRuntimeRead(logger *log.Logger, r *http.Request, duration time.Duration) {
	outcome := "slow"
	switch {
	case errors.Is(w.readErr, context.DeadlineExceeded), errors.Is(r.Context().Err(), context.DeadlineExceeded):
		outcome = "timeout"
	case errors.Is(w.readErr, context.Canceled), r.Context().Err() != nil:
		outcome = "canceled"
	case w.readErr != nil || w.status >= 400:
		outcome = "error"
	case duration < 3*time.Second:
		return
	}
	reqID := r.Header.Get("X-Capri-Request-ID")
	via := "direct"
	if reqID != "" {
		via = "relay"
	}
	logger.Printf("[runtime-read] route=%q via=%s req=%q runtime=%.64q status=%d duration_ms=%d outcome=%s",
		r.Pattern, via, reqID, w.runtimeID, w.status, duration.Milliseconds(), outcome)
}

func (w *requestLogWriter) WriteHeader(code int) {
	if w.status == 0 {
		w.status = code
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *requestLogWriter) Write(p []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	return w.ResponseWriter.Write(p)
}

func (w *requestLogWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (w *requestLogWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

// ServeMux sets Pattern during dispatch. Aggregate only by registered API
// pattern, never by a caller-supplied path, query string or session ID.
func (s *Server) withRequestLog(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reqID := r.Header.Get("X-Capri-Request-ID")
		api := strings.HasPrefix(r.URL.Path, "/api/")
		if !api && reqID == "" {
			next.ServeHTTP(w, r)
			return
		}
		start := time.Now()
		rw := &requestLogWriter{ResponseWriter: w}
		next.ServeHTTP(rw, r)
		if rw.status == 0 {
			rw.status = http.StatusOK
		}
		switch r.Pattern {
		case "POST " + capri.RuntimeModesPath, "POST " + capri.RuntimeModelsPath:
			rw.logRuntimeRead(log.Default(), r, time.Since(start))
		}
		if reqID != "" {
			log.Printf("[relay] req=%s server %s %s status=%d duration_ms=%d", reqID, r.Method, r.URL.Path, rw.status, time.Since(start).Milliseconds())
		}
		if api {
			s.countRequest(r.Pattern, rw.status, reqID != "")
		}
	})
}

func (s *Server) countRequest(pattern string, status int, relay bool) {
	// Unknown GETs fall through to the SPA handler. Unknown POSTs have no match.
	if !strings.HasPrefix(pattern, "GET /api/") && !strings.HasPrefix(pattern, "POST /api/") {
		pattern = "unmatched"
	}
	key := routeResult{pattern, status}
	s.countsMu.Lock()
	defer s.countsMu.Unlock()
	if s.counts == nil {
		s.counts = make(map[routeResult]requestCounts)
	}
	counts := s.counts[key]
	if relay {
		counts.relay++
	} else {
		counts.direct++
	}
	s.counts[key] = counts
}

// LogRequestCounts writes five-minute deltas to the local Host log.
// Shutdown flushes the remaining requests after HTTP handlers finish.
func (s *Server) LogRequestCounts(ctx context.Context) {
	ticker := time.NewTicker(5 * time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.flushRequestCounts(log.Default())
		}
	}
}

func (s *Server) flushRequestCounts(logger *log.Logger) {
	s.countsMu.Lock()
	batch := s.counts
	s.counts = nil
	s.countsMu.Unlock()

	version := buildinfo.EffectiveVersion()
	for route, counts := range batch {
		logger.Printf("[api-count] version=%s route=%q status=%d direct=%d relay=%d",
			version, route.pattern, route.status, counts.direct, counts.relay)
	}
}
