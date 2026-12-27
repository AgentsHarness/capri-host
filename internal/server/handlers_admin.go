package server

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

const statusClientClosedRequest = 499

func writeProtocolError(w http.ResponseWriter, err error) bool {
	var code int
	switch {
	case errors.Is(err, protocol.ErrInvalid):
		code = http.StatusBadRequest
	case errors.Is(err, protocol.ErrNotFound):
		code = http.StatusNotFound
	case errors.Is(err, protocol.ErrSessionInUse):
		writeJSON(w, http.StatusConflict, map[string]any{"ok": false, "error": protocol.ErrSessionInUse.Error(), "code": protocol.SessionInUseCode})
		return true
	case errors.Is(err, protocol.ErrConflict), errors.Is(err, protocol.ErrBusy):
		code = http.StatusConflict
	case errors.Is(err, protocol.ErrUnsupported):
		code = http.StatusUnprocessableEntity
	default:
		return false
	}
	writeJSON(w, code, map[string]any{"ok": false, "error": err.Error()})
	return true
}

// writeAgentError maps an agent-backed endpoint failure to a response.
// Three-tier contract (the frontend classifies on exactly this):
//   - host-side HTTPError / protocol error → keep its status code (400/404/409/422);
//   - client-canceled request (context.Canceled) → 499 (never 502);
//   - agent JSON-RPC rejection (RPCError / stdio.Rejection) → 200 + {ok:false, error, code?}
//     (or 409 for known state conflicts) — the agent is alive and answered;
//     the FE renders an operation/turn error row, never a connection error;
//   - transport failure (timeout / write error / boot failure) → 502
//     (bad gateway) — the host is fine, the upstream agent is not; the FE
//     still renders an operation error row but can tell the two apart.
//
// Unsupported-method replies keep their friendly 200 + ok:false form.
func writeAgentError(w http.ResponseWriter, method string, err error) {
	if writeProtocolError(w, err) {
		return
	}
	var he *protocol.HTTPError
	if errors.As(err, &he) {
		writeJSON(w, he.Code, map[string]any{"ok": false, "error": he.Msg})
		return
	}
	if errors.Is(err, context.Canceled) {
		writeJSON(w, statusClientClosedRequest, map[string]any{"ok": false, "error": "request canceled"})
		return
	}
	msg := err.Error()
	if methodUnsupported(msg) {
		var call *protocol.MethodError
		if errors.As(err, &call) {
			method = call.Method
		}
		writeJSON(w, 200, map[string]any{"ok": false, "error": fmt.Sprintf("「%s」不受支持: %s", method, msg)})
		return
	}
	var rpcErr *protocol.RPCError
	if errors.As(err, &rpcErr) {
		body := map[string]any{"ok": false, "error": msg}
		if rpcErr.Code != 0 {
			body["code"] = rpcErr.Code
		}
		writeJSON(w, 200, body)
		return
	}
	var rejected *stdio.Rejection
	if errors.As(err, &rejected) {
		redacted := stdio.RedactText(msg)
		if isRejectionConflict(redacted) {
			writeJSON(w, http.StatusConflict, map[string]any{"ok": false, "error": redacted})
			return
		}
		body := map[string]any{"ok": false, "error": redacted}
		if rejected.Code != 0 {
			body["code"] = rejected.Code
		}
		writeJSON(w, 200, body)
		return
	}
	writeJSON(w, 502, map[string]any{"ok": false, "error": msg})
}

func isRejectionConflict(msg string) bool {
	lower := strings.ToLower(msg)
	for _, pat := range []string{
		"forked history still references",
		"already has an active writer",
	} {
		if strings.Contains(lower, pat) {
			return true
		}
	}
	return false
}

// methodUnsupported reports whether an agent error message indicates the
// wire method is not implemented (-32601 method_not_found and friends).
func methodUnsupported(msg string) bool {
	lower := strings.ToLower(msg)
	for _, pat := range []string{
		"-32601", "method not found", "unknown method", "no such method",
		"not supported", "unsupported", "not implemented",
	} {
		if strings.Contains(lower, pat) {
			return true
		}
	}
	return false
}
