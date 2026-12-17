package rpc

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"

	"github.com/AgentsHarness/capri-host/internal/protocol"
)

const dshDB = "sessions/.segments/sessions.sqlite"

func visitDSHSegments(ctx context.Context, root *os.Root, id string, seen map[string]bool, visit func(*os.Root, dshLog) error) error {
	db, err := archiveDB(filepath.Join(root.Name(), dshDB))
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	defer db.Close()
	query := `SELECT s.session_id,s.header,coalesce(m.last_event_time,0) FROM sessions s LEFT JOIN session_summary m USING(session_id)`
	var args []any
	if id != "" {
		query += " WHERE s.session_id=?"
		args = append(args, id)
	}
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var key string
		var header []byte
		log := dshLog{db: db}
		if err := rows.Scan(&key, &header, &log.updated); err != nil {
			return err
		}
		seen[key] = true
		if json.Unmarshal(header, &log.dshHeader) != nil || log.ID != key || !log.visible() {
			continue
		}
		if err := visit(root, log); err != nil {
			return err
		}
	}
	return rows.Err()
}

// The native session_events view expands shared parent segments up to the
// fork point. Only archived sessions store their payloads outside SQLite.
func (log dshLog) segmentEvents(ctx context.Context, root *os.Root, visit func(dshEvent) error) error {
	rows, err := log.db.QueryContext(ctx, "SELECT type,time,codec,data FROM session_events WHERE session_id=? ORDER BY seq", log.ID)
	if err != nil {
		return err
	}
	defer rows.Close()
	decoder, err := readZstd(nil)
	if err != nil {
		return err
	}
	defer decoder.Close()
	for rows.Next() {
		var event dshEvent
		var codec int
		var data []byte
		if err := rows.Scan(&event.Type, &event.Time, &codec, &data); err != nil {
			return err
		}
		switch codec {
		case 0:
		case 1:
			data, err = decoder.DecodeAll(data, nil)
			if err != nil {
				return err
			}
		case 254:
			return log.coldEvents(ctx, root, visit)
		default:
			return protocol.ErrUnsupported
		}
		if err := json.Unmarshal(data, &event.Data); err != nil {
			return err
		}
		if err := visit(event); err != nil {
			return err
		}
	}
	return rows.Err()
}

func (log dshLog) coldEvents(ctx context.Context, root *os.Root, visit func(dshEvent) error) error {
	var archive, digest string
	var size int64
	err := log.db.QueryRowContext(ctx, `SELECT c.archive,c.sha256,c.bytes FROM sessions s
 JOIN cold_segments c ON c.segment_id=s.head_segment_id WHERE s.session_id=?`, log.ID).Scan(&archive, &digest, &size)
	if errors.Is(err, sql.ErrNoRows) {
		return protocol.ErrConflict
	}
	if err != nil {
		return err
	}
	if size <= 0 || size > 257<<20 || archive == "" || archive != dshSegment(archive) {
		return protocol.ErrInvalid
	}
	file, err := root.Open(filepath.Join(dshDB+".cold", archive+".jsonl.zst"))
	if err != nil {
		return err
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, size+1))
	hash := sha256.Sum256(data)
	if err != nil || int64(len(data)) != size || hex.EncodeToString(hash[:]) != digest {
		return protocol.ErrConflict
	}
	decoder, err := readZstd(bytes.NewReader(data))
	if err != nil {
		return err
	}
	defer decoder.Close()
	return log.scan(ctx, decoder, visit)
}
