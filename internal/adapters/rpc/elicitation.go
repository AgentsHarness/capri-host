package rpc

import "github.com/AgentsHarness/capri-host/internal/protocol"

func (p *peer) codexElicitation(id any, params object) {
	if id == nil {
		return
	}
	card := fields(params, "serverName", "message")
	switch params["mode"] {
	case "form", "openai/form", "openaiForm":
		card["mode"] = "form"
		card["requestedSchema"] = params["requestedSchema"]
	case "url":
		card["mode"] = "url"
		card["url"] = params["url"]
		card["elicitationId"] = params["elicitationId"]
		// Codex resolves the server request on accept. It has no separate
		// elicit_complete notification to dismiss a waiting card.
		card["waitForCompletion"] = false
	default:
		// A device-authenticated challenge cannot be accepted as a plain form.
		_ = p.reply(id, object{"action": "decline"})
		return
	}
	p.askElicitation(id, card)
}

func (p *peer) askElicitation(id any, card object) {
	p.ask(id, protocol.Interaction{Kind: protocol.MCPElicit, Elicitation: card}, func(answer protocol.Answer) error {
		if answer.Cancelled {
			return p.reply(id, object{"action": "cancel"})
		}
		result := object{"action": answer.OptionID}
		if answer.Content != nil {
			result["content"] = answer.Content
		}
		return p.reply(id, result)
	})
}
