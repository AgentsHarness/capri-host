package rpc

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	"github.com/klauspost/compress/zstd"
	_ "github.com/ncruces/go-sqlite3/driver"
	_ "github.com/ncruces/go-sqlite3/embed"
)

// Read committed WAL transactions too. SQLite's immutable mode would miss
// recent writes by the desktop app or a running CLI.
func archiveDB(path string) (*sql.DB, error) {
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
	uri := url.URL{Scheme: "file", Path: name, RawQuery: "mode=ro&_pragma=query_only(1)&_pragma=trusted_schema(0)&_pragma=busy_timeout(1500)"}
	return sql.Open("sqlite3", uri.String())
}

func readZstd(src io.Reader) (*zstd.Decoder, error) {
	return zstd.NewReader(src, zstd.WithDecoderConcurrency(1), zstd.WithDecoderLowmem(true), zstd.WithDecoderMaxMemory(128<<20))
}

// A concurrent append can leave the last JSON line or zstd frame incomplete.
// Consume complete lines only and never repair or truncate an agent's file.
func logScanner(src io.Reader) *bufio.Scanner {
	scanner := bufio.NewScanner(src)
	scanner.Buffer(make([]byte, 64<<10), 64<<20)
	scanner.Split(func(data []byte, atEOF bool) (int, []byte, error) {
		if atEOF && !bytes.Contains(data, []byte{'\n'}) && !json.Valid(data) {
			return 0, nil, nil
		}
		return bufio.ScanLines(data, atEOF)
	})
	return scanner
}

func scanLog(ctx context.Context, src io.Reader, visit func([]byte) error) error {
	scanner := logScanner(src)
	for scanner.Scan() {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := visit(scanner.Bytes()); err != nil {
			return err
		}
	}
	if errors.Is(scanner.Err(), io.ErrUnexpectedEOF) {
		return nil
	}
	return scanner.Err()
}
