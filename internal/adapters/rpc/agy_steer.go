package rpc

import (
	"context"

	"github.com/AgentsHarness/capri-host/internal/protocol"
)

type agySteer struct {
	ctx    context.Context
	prompt protocol.Prompt
	ack    chan error
}

func (p *peer) steerAGY(ctx context.Context, prompt protocol.Prompt) error {
	p.mu.Lock()
	budget := p.dshBudget
	p.mu.Unlock()
	if budget == nil || budget.agySteers == nil {
		return protocol.ErrBusy
	}
	req := agySteer{ctx: ctx, prompt: prompt, ack: make(chan error, 1)}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-budget.done:
		return protocol.ErrBusy
	case budget.agySteers <- req:
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case err := <-req.ack:
		return err
	}
}

type agyReply struct {
	result object
	err    error
}

func waitAGYReply(ctx context.Context, wait func(context.Context) (object, error)) <-chan agyReply {
	done := make(chan agyReply, 1)
	go func() {
		result, err := wait(ctx)
		done <- agyReply{result, err}
	}()
	return done
}

// agy accepts a new session/prompt during generation. One request returns
// immediately, the other owns the rest of the stream. Keep a single Host turn
// and its cancellation budget until the last outstanding request completes.
func (p *peer) waitAGYTurn(ctx context.Context, steers <-chan agySteer, wait func(context.Context) (object, error)) (object, error) {
	active := waitAGYReply(ctx, wait)
	for {
		select {
		case reply := <-active:
			return reply.result, reply.err
		case req := <-steers:
			next, err := p.client.BeginCall(req.ctx, object{
				"jsonrpc": "2.0", "method": "session/prompt",
				"params": object{"sessionId": p.id, "prompt": req.prompt.Blocks},
			})
			if err != nil {
				req.ack <- err
				continue
			}
			incoming := waitAGYReply(ctx, next)
			select {
			case reply := <-incoming:
				if reply.err != nil {
					req.ack <- steerError(reply.err)
					continue
				}
				if reply.result["stopReason"] != "end_turn" {
					req.ack <- protocol.ErrConflict
					continue
				}
			case reply := <-active:
				if reply.err != nil || reply.result["stopReason"] != "end_turn" {
					_ = p.Cancel(context.Background())
					req.ack <- protocol.ErrConflict
					return reply.result, reply.err
				}
				active = incoming
			}
			p.sink.Emit(protocol.Event{Type: protocol.Dequeue, Steered: req.prompt.Blocks})
			req.ack <- nil
		}
	}
}
