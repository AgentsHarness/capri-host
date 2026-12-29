package rpc

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

var (
	_ protocol.Brancher      = (*Driver)(nil)
	_ protocol.NativeRenamer = (*Driver)(nil)
	_ protocol.Rewinder      = (*Driver)(nil)
)

// Forked histories retain the original native message and turn IDs. Bind an
// anchor to its owning session so a copied anchor cannot target a sibling.
func branchEntryID(nativeID, turnID string) string {
	if nativeID == "" || turnID == "" {
		return ""
	}
	hash := sha256.Sum256([]byte(nativeID + "\x00" + turnID))
	return hex.EncodeToString(hash[:])
}

func (driver *Driver) branchPeer(source protocol.HistorySource) (*peer, error) {
	driver.mu.RLock()
	defer driver.mu.RUnlock()
	p := driver.peers[source.NativeID]
	if p == nil || p.driver != driver || p.client != driver.client || p.id == "" || p.id != source.NativeID ||
		p.publicID == "" || p.publicID != source.ID || p.cwd == "" || p.cwd != source.Cwd {
		return nil, protocol.ErrNotFound
	}
	return p, nil
}

type branchPoint struct {
	ID, Text string
	turn     int
}

func (driver *Driver) Branch(ctx context.Context, source protocol.HistorySource, action capri.BranchAction, entryID string) (protocol.BranchResult, error) {
	var out protocol.BranchResult
	if action != capri.BranchActionList && action != capri.BranchActionClone && action != capri.BranchActionFork {
		return out, protocol.ErrUnsupported
	}
	if (action == capri.BranchActionFork) != (entryID != "") {
		return out, protocol.ErrInvalid
	}
	if driver.Kind == "agy" {
		return driver.branchAGY(ctx, source, action, entryID)
	}
	p, err := driver.branchPeer(source)
	if err != nil {
		if action == capri.BranchActionClone && source.NativeID != "" && source.ID == driver.ArchiveID(source.NativeID) {
			return driver.cloneArchive(ctx, source)
		}
		return out, err
	}
	var points []branchPoint
	var turns []object
	switch driver.Kind {
	case "dsh":
		if action != capri.BranchActionClone {
			points, err = p.dshBranchPoints(ctx)
		}
	case "codex":
		points, turns, err = p.codexBranchPoints(ctx, false)
	default:
		return out, protocol.ErrUnsupported
	}
	if err != nil {
		return out, err
	}
	if action == capri.BranchActionList {
		out.Data.Messages = make([]capri.BranchMessage, 0, len(points))
	}
	var selected branchPoint
	for _, point := range points {
		id := branchEntryID(source.NativeID, point.ID)
		if action == capri.BranchActionList {
			out.Data.Messages = append(out.Data.Messages, capri.BranchMessage{EntryID: id, Text: protocol.BranchPreview(point.Text)})
		} else if id == entryID {
			selected = point
		}
	}
	if action == capri.BranchActionList {
		return out, nil
	}
	if action == capri.BranchActionFork && selected.ID == "" {
		return out, protocol.ErrInvalid
	}
	if driver.Kind == "codex" {
		driver.start.Lock()
		defer driver.start.Unlock()
		out.Session, err = p.forkCodex(ctx, turns, selected)
	} else {
		out.Session, err = p.forkDSH(ctx, action, selected.ID)
	}
	return out, err
}

// Borrow only the RPC connection. The source stays detached throughout the
// native fork, and the child is the only session opened for writing.
func (driver *Driver) cloneArchive(ctx context.Context, source protocol.HistorySource) (protocol.BranchResult, error) {
	var out protocol.BranchResult
	err := driver.withCatalog(ctx, func(client *stdio.Client) error {
		if driver.peers[source.NativeID] != nil {
			return protocol.ErrConflict
		}
		p := &peer{driver: driver, client: client, id: source.NativeID, cwd: source.Cwd}
		var err error
		switch driver.Kind {
		case "codex":
			_, turns, readErr := p.codexBranchPoints(ctx, false)
			if readErr != nil {
				return readErr
			}
			out.Session, err = p.forkCodex(ctx, turns, branchPoint{})
		case "dsh":
			out.Session, err = p.forkDSH(ctx, capri.BranchActionClone, "")
		default:
			return protocol.ErrUnsupported
		}
		return err
	})
	return out, err
}

func (p *peer) dshBranch(ctx context.Context, params object) (object, error) {
	params["sessionId"], params["cwd"] = p.id, p.cwd
	result, err := call(p.client, ctx, "_capri/branch", params)
	if err == nil && result["sessionId"] != p.id {
		return nil, protocol.ErrConflict
	}
	return result, err
}

func (p *peer) dshBranchPoints(ctx context.Context) ([]branchPoint, error) {
	result, err := p.dshBranch(ctx, object{"action": "list"})
	if err != nil {
		return nil, err
	}
	var data struct{ Items []branchPoint }
	if decodeResult(result, &data) != nil || data.Items == nil {
		return nil, protocol.ErrConflict
	}
	seen := map[string]bool{}
	for _, point := range data.Items {
		if point.ID == "" || seen[point.ID] {
			return nil, protocol.ErrConflict
		}
		seen[point.ID] = true
	}
	return data.Items, nil
}

func (p *peer) forkDSH(ctx context.Context, action, promptID string) (*protocol.DiscoveredSession, error) {
	result, err := p.dshBranch(ctx, object{"action": action, "promptId": promptID})
	if err != nil {
		return nil, err
	}
	var data struct {
		ChildID, Cwd, Title string
		Created             int64
	}
	if decodeResult(result, &data) != nil || data.ChildID == "" || data.ChildID == p.id || data.Cwd != p.cwd {
		return nil, protocol.ErrConflict
	}
	return &protocol.DiscoveredSession{
		HistorySource: protocol.HistorySource{ID: publicSessionID("dsh", data.ChildID), NativeID: data.ChildID, Cwd: p.cwd},
		Title:         data.Title, Created: data.Created, Updated: data.Created,
	}, nil
}

// agy ACP exposes titles for reading only.
func (driver *Driver) UseHostTitles() bool { return driver.Kind == "agy" }

func (driver *Driver) Rename(ctx context.Context, session protocol.Peer, title string) (string, error) {
	p, ok := session.(*peer)
	if !ok || p == nil || p.driver != driver {
		return "", protocol.ErrConflict
	}
	owned, err := driver.branchPeer(protocol.HistorySource{ID: p.publicID, NativeID: p.id, Cwd: p.cwd})
	if err != nil || owned != p {
		return "", protocol.ErrConflict
	}
	name := strings.TrimSpace(strings.Join(strings.FieldsFunc(title, func(r rune) bool { return r == '\r' || r == '\n' }), " "))
	if name == "" {
		return "", protocol.ErrInvalid
	}
	switch driver.Kind {
	case "codex":
		if _, err := p.codexBranchThread(ctx); err != nil {
			return "", err
		}
		_, err = call(p.client, ctx, "thread/name/set", object{"threadId": p.id, "name": name})
	case "dsh":
		var result object
		result, err = p.dshBranch(ctx, object{"action": "rename", "title": name})
		name = stdio.Text(result["title"])
		if err == nil && name == "" {
			return "", protocol.ErrConflict
		}
	default:
		return "", protocol.ErrUnsupported
	}
	return name, err
}
