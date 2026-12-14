package pi

import (
	"context"
	"strings"
	"unicode"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

func (p *peer) Commands(ctx context.Context) ([]protocol.Command, error) {
	raw, err := p.Call(ctx, object{"type": "get_commands"})
	if err != nil {
		return nil, err
	}
	commands := []protocol.Command{}
	for _, row := range stdio.List(raw["commands"]) {
		item := stdio.Map(row)
		name := stdio.Text(item["name"])
		if name == "" || strings.HasPrefix(name, "/") || strings.IndexFunc(name, unicode.IsSpace) >= 0 {
			continue
		}
		commands = append(commands, protocol.Command{Name: name, Description: stdio.Text(item["description"]), Source: stdio.Text(item["source"])})
	}
	return commands, nil
}
