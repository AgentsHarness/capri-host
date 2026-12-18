package pi

import (
	"context"
	"errors"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

func (p *peer) Commands(ctx context.Context) ([]protocol.Command, error) {
	raw, err := p.Call(ctx, object{"type": "get_commands"})
	if err != nil {
		return nil, err
	}
	rows := stdio.List(raw["commands"])
	if rows == nil {
		return nil, errors.New("pi: invalid get_commands response")
	}
	commands := make([]protocol.Command, 0, len(rows))
	for _, row := range rows {
		item := stdio.Map(row)
		name := stdio.Text(item["name"])
		if strings.HasPrefix(name, commandPrefix) {
			continue
		}
		source := stdio.Text(item["source"])
		if source == "skill" && name != "" && !strings.HasPrefix(name, "skill:") {
			name = "skill:" + name
		}
		commands = append(commands, protocol.Command{Name: name, Description: stdio.Text(item["description"]), Source: source, ArgHint: stdio.Text(item["argumentHint"])})
	}
	return commands, nil
}
