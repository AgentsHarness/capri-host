package rpc

import (
	"context"
	"encoding/base64"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

func (p *peer) readCodexRealtime(ctx context.Context, input object) (any, error) {
	switch actionName(input) {
	case "streams":
		return p.streams.read(input, "realtime")
	case "voices":
		return call(p.client, ctx, "thread/realtime/listVoices", object{})
	case "history":
		params := fields(input, "cursor", "limit", "order", "afterPosition", "fromObservedAtMs", "toObservedAtMs", "eventId", "snapshotEnd", "requiredThroughPosition")
		if id := stdio.Text(input["realtimeSessionId"]); id != "" {
			params["sessionId"] = id
		}
		return p.threadCall(ctx, "thread/realtime/list", params)
	}
	return nil, protocol.ErrInvalid
}

func (p *peer) changeCodexRealtime(ctx context.Context, input object) (any, error) {
	if actionName(input) == "start" {
		params := fields(input, "model", "prompt", "version", "outputModality", "includeStartupContext", "initialItems",
			"realtimeStartInstructions", "realtimeEndInstructions", "realtimeSessionId", "voiceSessionId",
			"backendReasoningStatus", "clientManagedHandoffs", "codexResponseHandoffMode", "codexResponseHandoffChannelPrefixes",
			"codexResponsesAsItems", "codexResponseItemPrefix", "delegationAckFiller", "flushTranscriptTailOnSessionEnd")
		params["transport"] = object{"type": "websocket"}
		row, err := p.streams.start("realtime", stdio.Text(input["outputModality"]))
		if err != nil {
			return nil, err
		}
		if _, err = p.threadCall(ctx, "thread/realtime/start", params); err != nil {
			p.streams.finish(row, nil, err)
			return nil, err
		}
		return row.handle(), nil
	}
	row, err := p.streams.get(input, "realtime")
	if err != nil {
		return nil, err
	}
	switch actionName(input) {
	case "stop":
		return p.stopStream(ctx, row)
	case "text", "speech":
		text := stdio.Text(input["text"])
		if strings.TrimSpace(text) == "" {
			return nil, protocol.ErrInvalid
		}
		method := "thread/realtime/appendText"
		params := object{"text": text}
		if input["action"] == "speech" {
			method = "thread/realtime/appendSpeech"
		} else if role, ok := input["role"]; ok {
			switch role {
			case "user", "developer", "assistant":
				params["role"] = role
			default:
				return nil, protocol.ErrInvalid
			}
		}
		_, err = p.threadCall(ctx, method, params)
	case "audio":
		audio := stdio.Map(input["audio"])
		data, e := base64.StdEncoding.DecodeString(stdio.Text(audio["data"]))
		channels, rate := number(audio["numChannels"]), number(audio["sampleRate"])
		if e != nil || len(data) == 0 || channels <= 0 || channels > 8 || rate <= 0 || rate > 384000 || int64(len(data))%(2*channels) != 0 {
			return nil, protocol.ErrInvalid
		}
		chunk := fields(audio, "data", "numChannels", "sampleRate")
		chunk["samplesPerChannel"] = int64(len(data)) / (2 * channels)
		_, err = p.threadCall(ctx, "thread/realtime/appendAudio", object{"audio": chunk})
	default:
		return nil, protocol.ErrInvalid
	}
	if err != nil {
		return nil, err
	}
	return row.handle(), nil
}
