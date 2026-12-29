package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type sessionLibrary interface {
	StreamHistory(context.Context, capri.NativeSearchRequest, func([]capri.NativeSessionHit)) ([]capri.NativeSessionHit, bool, error)
	ArchivedSessions(context.Context, string) ([]capri.NativeSessionHit, error)
	ChangeArchive(context.Context, capri.ArchiveChange) (capri.NativeSessionHit, error)
}

func (s *Server) registerLibraryRoutes(mux *http.ServeMux) {
	library, ok := s.bridge.(sessionLibrary)
	if !ok {
		return
	}
	for _, path := range []string{capri.NativeSearchPath, capri.ArchivedSessionsPath, capri.ChangeArchivePath} {
		mux.HandleFunc("POST "+path, func(w http.ResponseWriter, r *http.Request) {
			ctx, cancel := context.WithTimeout(r.Context(), 22*time.Second)
			defer cancel()
			var result any
			var bootstrapping bool
			var err error
			if path == capri.ChangeArchivePath {
				var change capri.ArchiveChange
				if readJSON(r, &change) != nil {
					writeProtocolError(w, protocol.ErrInvalid)
					return
				}
				result, err = library.ChangeArchive(ctx, change)
			} else {
				var req capri.NativeSearchRequest
				if readJSON(r, &req) != nil || req.RuntimeID == "" {
					writeProtocolError(w, protocol.ErrInvalid)
					return
				}
				if path == capri.NativeSearchPath {
					// A direct FE can opt in. Relays and older clients receive the
					// same single JSON response without any broadcast search data.
					if flusher, ok := w.(http.Flusher); ok && r.Header.Get("Accept") == "text/event-stream" {
						streamHistory(ctx, library, req, w, flusher)
						return
					}
					result, bootstrapping, err = library.StreamHistory(ctx, req, nil)
				} else {
					var hits []capri.NativeSessionHit
					hits, err = library.ArchivedSessions(ctx, req.RuntimeID)
					if err == nil {
						result = dedupeArchivedHits(hits)
					}
				}
			}
			if err != nil {
				if path == capri.ChangeArchivePath {
					err = mapArchiveChangeError(err)
				}
				writeAgentError(w, path, err)
				return
			}
			resp := map[string]any{"ok": true, "result": result}
			if bootstrapping {
				resp["bootstrapping"] = true
			}
			writeJSON(w, http.StatusOK, resp)
		})
	}
}

func dedupeArchivedHits(hits []capri.NativeSessionHit) []capri.NativeSessionHit {
	if len(hits) < 2 {
		return hits
	}
	index := make(map[string]int, len(hits))
	out := make([]capri.NativeSessionHit, 0, len(hits))
	for _, hit := range hits {
		if hit.SessionID == "" {
			out = append(out, hit)
			continue
		}
		if pos, exists := index[hit.SessionID]; exists {
			if preferArchivedHit(hit, out[pos]) {
				out[pos] = hit
			}
			continue
		}
		index[hit.SessionID] = len(out)
		out = append(out, hit)
	}
	slices.SortStableFunc(out, func(a, b capri.NativeSessionHit) int {
		return compareArchivedTime(b.UpdatedAt, a.UpdatedAt)
	})
	return out
}

func preferArchivedHit(candidate, current capri.NativeSessionHit) bool {
	if c := compareArchivedTime(candidate.UpdatedAt, current.UpdatedAt); c != 0 {
		return c > 0
	}
	candSummary := strings.TrimSpace(candidate.Summary)
	currSummary := strings.TrimSpace(current.Summary)
	if (candSummary != "") != (currSummary != "") {
		return candSummary != ""
	}
	return false
}

func compareArchivedTime(a, b string) int {
	ta, errA := time.Parse(time.RFC3339Nano, a)
	tb, errB := time.Parse(time.RFC3339Nano, b)
	if errA == nil && errB == nil {
		return ta.Compare(tb)
	}
	return strings.Compare(a, b)
}

func mapArchiveChangeError(err error) error {
	if err == nil || errors.Is(err, context.Canceled) {
		return err
	}
	var he *protocol.HTTPError
	if errors.As(err, &he) {
		return err
	}
	var msg string
	var rejected *stdio.Rejection
	var rpcErr *protocol.RPCError
	switch {
	case errors.As(err, &rejected):
		msg = stdio.RedactText(rejected.Message)
	case errors.As(err, &rpcErr):
		msg = stdio.RedactText(rpcErr.Msg)
	default:
		return err
	}
	if isArchiveConflictMessage(msg) {
		return &protocol.HTTPError{Code: http.StatusConflict, Msg: msg}
	}
	return err
}

func isArchiveConflictMessage(msg string) bool {
	lower := strings.ToLower(msg)
	for _, pat := range []string{
		"forked history still references",
		"still references",
		"cannot delete",
		"cannot archive",
		"cannot unarchive",
		"already archived",
		"not archived",
		"active writer",
		"会话已移出归档",
	} {
		if strings.Contains(lower, pat) {
			return true
		}
	}
	return false
}

func streamHistory(ctx context.Context, library sessionLibrary, req capri.NativeSearchRequest, w http.ResponseWriter, flusher http.Flusher) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Accel-Buffering", "no")
	rc := http.NewResponseController(w)
	defer rc.SetWriteDeadline(time.Time{})
	write := func(body map[string]any) {
		data, err := json.Marshal(body)
		if err != nil || !writeSSEFrame(w, flusher, rc, data) {
			cancel()
		}
	}
	result, bootstrapping, err := library.StreamHistory(ctx, req, func(hits []capri.NativeSessionHit) {
		write(map[string]any{"ok": true, "partial": true, "result": hits})
	})
	if err != nil {
		write(map[string]any{"ok": false, "error": err.Error()})
		return
	}
	final := map[string]any{"ok": true, "result": result}
	if bootstrapping {
		final["bootstrapping"] = true
	}
	write(final)
}
