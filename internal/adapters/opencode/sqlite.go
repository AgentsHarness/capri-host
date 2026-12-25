package opencode

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	_ "github.com/ncruces/go-sqlite3/driver"
	_ "github.com/ncruces/go-sqlite3/embed"
)

const sessionColumns = `id, parent_id, project_id, directory, title, agent, model, permission, revert, cost, tokens_input, tokens_output, tokens_reasoning, tokens_cache_read, tokens_cache_write, time_created, time_updated, time_archived`

// openReadOnlyDB opens OpenCode's opencode.db in read-only WAL-aware mode so
// committed transactions from a running daemon or CLI remain visible without
// ever modifying or creating the database.
func (d *Driver) openReadOnlyDB() (*sql.DB, error) {
	path := d.dbPath()
	if path == "" {
		return nil, os.ErrNotExist
	}
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, protocol.ErrInvalid
	}
	name := filepath.ToSlash(path)
	if !strings.HasPrefix(name, "/") {
		name = "/" + name
	}
	uri := url.URL{
		Scheme:   "file",
		Path:     name,
		RawQuery: "mode=ro&_pragma=query_only(1)&_pragma=trusted_schema(0)&_pragma=busy_timeout(1500)",
	}
	return sql.Open("sqlite3", uri.String())
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanSessionRow(s rowScanner) (ocSessionInfo, error) {
	var (
		info                                         ocSessionInfo
		parentID, projectID, title, agent            sql.NullString
		modelJSON, permJSON, revertJSON              sql.NullString
		timeArchived                                 sql.NullInt64
		cost                                         float64
		tokIn, tokOut, tokReason, tokCacheR, tokCach int64
	)
	if err := s.Scan(
		&info.ID,
		&parentID,
		&projectID,
		&info.Location.Directory,
		&title,
		&agent,
		&modelJSON,
		&permJSON,
		&revertJSON,
		&cost,
		&tokIn,
		&tokOut,
		&tokReason,
		&tokCacheR,
		&tokCach,
		&info.Time.Created,
		&info.Time.Updated,
		&timeArchived,
	); err != nil {
		return ocSessionInfo{}, err
	}
	info.ParentID = parentID.String
	info.ProjectID = projectID.String
	info.Title = title.String
	info.Agent = agent.String
	info.Cost = cost
	info.Tokens = ocTokens{
		Input:     tokIn,
		Output:    tokOut,
		Reasoning: tokReason,
		Cache: ocCacheTokens{
			Read:  tokCacheR,
			Write: tokCach,
		},
	}
	if timeArchived.Valid {
		info.Time.Archived = timeArchived.Int64
	}
	if modelJSON.Valid && strings.TrimSpace(modelJSON.String) != "" {
		var m ocModelRef
		if json.Unmarshal([]byte(modelJSON.String), &m) == nil && m.fullID() != "" {
			info.Model = &m
		}
	}
	if permJSON.Valid && strings.TrimSpace(permJSON.String) != "" {
		var rules []ocPermissionRule
		if json.Unmarshal([]byte(permJSON.String), &rules) == nil {
			info.Permissions = rules
		}
	}
	if revertJSON.Valid && strings.TrimSpace(revertJSON.String) != "" {
		var rev ocRevert
		if json.Unmarshal([]byte(revertJSON.String), &rev) == nil && rev.MessageID != "" {
			info.Revert = &rev
		}
	}
	return info, nil
}

func (d *Driver) sessionByIDSQLite(ctx context.Context, nativeID string) (ocSessionInfo, error) {
	db, err := d.openReadOnlyDB()
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return ocSessionInfo{}, protocol.ErrNotFound
		}
		return ocSessionInfo{}, err
	}
	defer db.Close()
	row := db.QueryRowContext(ctx, `SELECT `+sessionColumns+` FROM session_v2 WHERE id = ?`, nativeID)
	info, err := scanSessionRow(row)
	if errors.Is(err, sql.ErrNoRows) {
		return ocSessionInfo{}, protocol.ErrNotFound
	}
	return info, err
}

func (d *Driver) listSessionsSQLite(ctx context.Context, archived bool) ([]protocol.DiscoveredSession, error) {
	db, err := d.openReadOnlyDB()
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return []protocol.DiscoveredSession{}, nil
		}
		return nil, err
	}
	defer db.Close()
	archivedClause := "time_archived IS NULL"
	if archived {
		archivedClause = "time_archived IS NOT NULL"
	}
	query := `SELECT ` + sessionColumns + ` FROM session_v2 WHERE (parent_id IS NULL OR parent_id = '') AND ` + archivedClause + ` ORDER BY time_updated DESC`
	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]protocol.DiscoveredSession, 0)
	for rows.Next() {
		info, err := scanSessionRow(rows)
		if err != nil {
			return nil, err
		}
		if disc, ok := d.discoveredSession(info); ok {
			out = append(out, disc)
		}
	}
	return out, rows.Err()
}

func (d *Driver) fetchMessagesSQLite(ctx context.Context, nativeID string) ([]ocMessage, error) {
	db, err := d.openReadOnlyDB()
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, protocol.ErrNotFound
		}
		return nil, err
	}
	defer db.Close()

	rows, err := db.QueryContext(ctx, `SELECT id, type, time_created, data FROM session_message WHERE session_id = ? ORDER BY seq ASC`, nativeID)
	if err != nil {
		return nil, err
	}
	var msgs []ocMessage
	for rows.Next() {
		var (
			id, msgType, raw string
			timeCreated      int64
		)
		if err := rows.Scan(&id, &msgType, &timeCreated, &raw); err != nil {
			rows.Close()
			return nil, err
		}
		var m ocMessage
		if raw != "" {
			_ = json.Unmarshal([]byte(raw), &m)
		}
		m.ID = id
		m.Type = msgType
		if m.Time.Created == 0 {
			m.Time.Created = timeCreated
		}
		msgs = append(msgs, m)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()

	partsByMsg := make(map[string][]json.RawMessage)
	pRows, err := db.QueryContext(ctx, `SELECT message_id, data FROM session_part WHERE session_id = ? ORDER BY message_id ASC, ordinal ASC`, nativeID)
	if err == nil {
		for pRows.Next() {
			var msgID, raw string
			if err := pRows.Scan(&msgID, &raw); err != nil {
				break
			}
			if raw != "" {
				partsByMsg[msgID] = append(partsByMsg[msgID], json.RawMessage(raw))
			}
		}
		_ = pRows.Close()
	}

	for i := range msgs {
		if len(msgs[i].Content) == 0 {
			if parts := partsByMsg[msgs[i].ID]; len(parts) > 0 {
				msgs[i].Content = parts
			}
		}
		if msgs[i].Type == "user" {
			for j := range msgs[i].Files {
				f := &msgs[i].Files[j]
				if f.Data != "" {
					continue
				}
				if data, mime := lookupBlobBase64(ctx, db, f.BlobID, f.Hash); data != "" {
					f.Data = data
					if f.Mime == "" {
						f.Mime = mime
					}
				}
			}
		}
	}
	return msgs, nil
}

func lookupBlobBase64(ctx context.Context, db *sql.DB, blobID, hash string) (string, string) {
	if blobID == "" && hash == "" {
		return "", ""
	}
	var (
		mime string
		raw  []byte
		err  error
	)
	if blobID != "" {
		err = db.QueryRowContext(ctx, `SELECT b.mime, b.data FROM blob_v2 v JOIN blob b ON b.hash = v.hash WHERE v.id = ?`, blobID).Scan(&mime, &raw)
	}
	if (err != nil || len(raw) == 0) && hash != "" {
		err = db.QueryRowContext(ctx, `SELECT mime, data FROM blob WHERE hash = ?`, hash).Scan(&mime, &raw)
	}
	if err != nil || len(raw) == 0 {
		return "", ""
	}
	return base64.StdEncoding.EncodeToString(raw), mime
}

func escapeLike(q string) string {
	r := strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)
	return "%" + r.Replace(strings.ToLower(q)) + "%"
}

func (d *Driver) searchSessionsSQLite(ctx context.Context, query string, limit int) ([]protocol.HistoryMatch, error) {
	db, err := d.openReadOnlyDB()
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return []protocol.HistoryMatch{}, nil
		}
		return nil, err
	}
	defer db.Close()
	pattern := escapeLike(strings.TrimSpace(query))
	const sqlQuery = `
SELECT ` + sessionColumns + `
FROM session_v2 s
WHERE (s.parent_id IS NULL OR s.parent_id = '')
  AND s.time_archived IS NULL
  AND (
    LOWER(COALESCE(s.title, '')) LIKE ? ESCAPE '\'
    OR EXISTS (
      SELECT 1 FROM session_message m
      WHERE m.session_id = s.id AND m.type IN ('user', 'assistant') AND LOWER(m.data) LIKE ? ESCAPE '\'
    )
    OR EXISTS (
      SELECT 1 FROM session_part p
      WHERE p.session_id = s.id AND p.type = 'text' AND LOWER(p.data) LIKE ? ESCAPE '\'
    )
  )
ORDER BY s.time_updated DESC
LIMIT ?`
	rows, err := db.QueryContext(ctx, sqlQuery, pattern, pattern, pattern, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	hits := make([]protocol.HistoryMatch, 0)
	for rows.Next() {
		info, err := scanSessionRow(rows)
		if err != nil {
			return nil, err
		}
		if disc, ok := d.discoveredSession(info); ok {
			hits = append(hits, protocol.HistoryMatch{DiscoveredSession: disc})
		}
	}
	return hits, rows.Err()
}

func (d *Driver) savedPermissionsSQLite(ctx context.Context, nativeID string) ([]ocSavedPermission, error) {
	db, err := d.openReadOnlyDB()
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return []ocSavedPermission{}, nil
		}
		return nil, err
	}
	defer db.Close()
	var projectID string
	if err := db.QueryRowContext(ctx, `SELECT project_id FROM session_v2 WHERE id = ?`, nativeID).Scan(&projectID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return []ocSavedPermission{}, nil
		}
		return nil, err
	}
	rows, err := db.QueryContext(ctx, `SELECT id, project_id, action, resource, time_created, time_updated FROM permission WHERE project_id = ? ORDER BY time_updated DESC`, projectID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]ocSavedPermission, 0)
	for rows.Next() {
		var p ocSavedPermission
		if err := rows.Scan(&p.ID, &p.ProjectID, &p.Action, &p.Resource, &p.Time.Created, &p.Time.Updated); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

func (d *Driver) childSessionsSQLite(ctx context.Context, parentNativeID string) ([]ocSessionInfo, error) {
	db, err := d.openReadOnlyDB()
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return []ocSessionInfo{}, nil
		}
		return nil, err
	}
	defer db.Close()
	rows, err := db.QueryContext(ctx, `SELECT `+sessionColumns+` FROM session_v2 WHERE parent_id = ? ORDER BY time_created ASC`, parentNativeID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]ocSessionInfo, 0)
	for rows.Next() {
		info, err := scanSessionRow(rows)
		if err != nil {
			return nil, err
		}
		if info.ID != "" {
			out = append(out, info)
		}
	}
	return out, rows.Err()
}

func (d *Driver) sessionJobsSQLite(ctx context.Context, parentNativeID string) ([]ocJob, error) {
	db, err := d.openReadOnlyDB()
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return []ocJob{}, nil
		}
		return nil, err
	}
	defer db.Close()
	rows, err := db.QueryContext(ctx, `SELECT id, session_id, child_session_id, kind, title, status, output, error, time_created, time_updated FROM job WHERE session_id = ? ORDER BY time_created ASC`, parentNativeID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]ocJob, 0)
	for rows.Next() {
		var (
			j                   ocJob
			childID, title      sql.NullString
			output, errText     sql.NullString
			created, updated    int64
		)
		if err := rows.Scan(&j.ID, &j.SessionID, &childID, &j.Kind, &title, &j.Status, &output, &errText, &created, &updated); err != nil {
			return nil, err
		}
		j.ChildSessionID = childID.String
		j.Title = title.String
		j.Output = output.String
		j.Error = errText.String
		j.Time.Started = created
		j.Time.Completed = updated
		out = append(out, j)
	}
	return out, rows.Err()
}
