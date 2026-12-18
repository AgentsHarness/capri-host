package rpc

import (
	"context"
	"encoding/base64"
	"path/filepath"
	"strings"
	"unicode/utf8"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

func (p *peer) filePath(value any) (string, error) {
	path := stdio.Text(value)
	if strings.TrimSpace(path) == "" || strings.IndexByte(path, 0) >= 0 {
		return "", protocol.ErrInvalid
	}
	if !filepath.IsAbs(path) {
		path = filepath.Join(p.cwd, path)
	}
	return filepath.Clean(path), nil
}

func (p *peer) readCodexFiles(ctx context.Context, input object) (any, error) {
	switch actionName(input) {
	case "monitors":
		return p.streams.read(input, "watch", "fuzzy")
	case "search":
		return call(p.client, ctx, "fuzzyFileSearch", object{"query": input["query"], "roots": []string{p.cwd}})
	}
	path, err := p.filePath(input["path"])
	if err != nil {
		return nil, err
	}
	params := object{"path": path}
	switch actionName(input) {
	case "stat":
		return call(p.client, ctx, "fs/getMetadata", params)
	case "list":
		return call(p.client, ctx, "fs/readDirectory", params)
	case "read":
		reply, err := call(p.client, ctx, "fs/readFile", params)
		if err != nil {
			return nil, err
		}
		data, err := base64.StdEncoding.DecodeString(stdio.Text(reply["dataBase64"]))
		if err != nil {
			return nil, err
		}
		if utf8.Valid(data) && !strings.ContainsRune(string(data), 0) {
			return object{"content": string(data)}, nil
		}
		return reply, nil
	}
	return nil, protocol.ErrInvalid
}

func (p *peer) changeCodexFiles(ctx context.Context, input object) (any, error) {
	path, err := p.filePath(input["path"])
	if err != nil {
		return nil, err
	}
	params := object{"path": path, "recursive": input["recursive"] == true}
	switch actionName(input) {
	case "write":
		text, ok := input["content"].(string)
		if !ok && input["empty"] != true {
			return nil, protocol.ErrInvalid
		}
		return call(p.client, ctx, "fs/writeFile", object{"path": path, "dataBase64": base64.StdEncoding.EncodeToString([]byte(text))})
	case "mkdir":
		return call(p.client, ctx, "fs/createDirectory", params)
	case "unique":
		params = fields(input, "subdirectories")
		params["path"] = path
		if rel, err := filepath.Rel(p.cwd, path); err == nil && filepath.IsLocal(rel) {
			params["resolveSymlinksThrough"] = p.cwd
		}
		return call(p.client, ctx, "fs/createUniqueDirectory", params)
	case "copy":
		dest, err := p.filePath(input["destinationPath"])
		if err != nil {
			return nil, err
		}
		return call(p.client, ctx, "fs/copy", object{"sourcePath": path, "destinationPath": dest, "recursive": params["recursive"]})
	case "remove":
		if rel, err := filepath.Rel(path, p.cwd); err == nil && filepath.IsLocal(rel) {
			return nil, protocol.ErrInvalid
		}
		params["force"] = input["force"] == true
		return call(p.client, ctx, "fs/remove", params)
	}
	return nil, protocol.ErrInvalid
}

func (p *peer) watchCodexFiles(ctx context.Context, input object) (any, error) {
	switch actionName(input) {
	case "watch":
		path, err := p.filePath(input["path"])
		if err != nil {
			return nil, err
		}
		row, err := p.streams.start("watch", path)
		if err != nil {
			return nil, err
		}
		if _, err = call(p.client, ctx, "fs/watch", object{"path": path, "watchId": row.id}); err != nil {
			p.streams.finish(row, nil, err)
			return nil, err
		}
		return row.handle(), nil
	case "query":
		query := stdio.Text(input["query"])
		if query == "" {
			return nil, protocol.ErrInvalid
		}
		var row *codexStream
		var err error
		fresh := stdio.Text(input["streamId"]) == ""
		if fresh {
			row, err = p.streams.start("fuzzy", p.cwd)
			if err != nil {
				return nil, err
			}
			if _, err = call(p.client, ctx, "fuzzyFileSearch/sessionStart", object{"sessionId": row.id, "roots": []string{p.cwd}}); err != nil {
				p.streams.finish(row, nil, err)
				return nil, err
			}
		} else {
			row, err = p.streams.get(input, "fuzzy")
			if err != nil {
				return nil, err
			}
		}
		if _, err = call(p.client, ctx, "fuzzyFileSearch/sessionUpdate", object{"sessionId": row.id, "query": query}); err != nil {
			if fresh {
				_, _ = p.stopStream(ctx, row)
			}
			return nil, err
		}
		return row.handle(), nil
	case "stop":
		row, err := p.streams.get(input, "watch", "fuzzy")
		if err != nil {
			return nil, err
		}
		return p.stopStream(ctx, row)
	}
	return nil, protocol.ErrInvalid
}
