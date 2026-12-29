package rpc

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"

	"github.com/AgentsHarness/capri-host/internal/adapters/archivedb"
	"github.com/klauspost/compress/zstd"
)

func archiveDB(path string) (*sql.DB, error) {
	return archivedb.Open(path)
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
