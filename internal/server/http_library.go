package server

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type sessionLibrary interface {
	StreamHistory(context.Context, capri.NativeSearchRequest, func([]capri.NativeSessionHit)) ([]capri.NativeSessionHit, error)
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
					result, err = library.StreamHistory(ctx, req, nil)
				} else {
					result, err = library.ArchivedSessions(ctx, req.RuntimeID)
				}
			}
			if err != nil {
				writeAgentError(w, path, err)
				return
			}
			writeJSON(w, http.StatusOK, map[string]any{"ok": true, "result": result})
		})
	}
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
	result, err := library.StreamHistory(ctx, req, func(hits []capri.NativeSessionHit) {
		write(map[string]any{"ok": true, "partial": true, "result": hits})
	})
	if err != nil {
		write(map[string]any{"ok": false, "error": err.Error()})
		return
	}
	write(map[string]any{"ok": true, "result": result})
}
