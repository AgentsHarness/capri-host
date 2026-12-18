package protocol

import (
	"context"
	"regexp"
	"strings"
	"unicode"

	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// Command contains only public completion metadata, never the extension path.
type Command = capri.Command

type Commands interface {
	Commands(context.Context) ([]Command, error)
}

var (
	camelWord   = regexp.MustCompile(`([a-z0-9])([A-Z])`)
	accountWord = regexp.MustCompile(`(?i)(^|[^a-z0-9])(accounts?|billing|balances?|quotas?|credits?|rate[-_ ]?limits?|payments?|subscriptions?|usage)([^a-z0-9]|$)`)
)

// AccountOperation is for native commands and configuration keys. Token
// counts, context windows and model routing remain part of a session.
func AccountOperation(name string) bool {
	return accountWord.MatchString(camelWord.ReplaceAllString(name, "$1-$2"))
}

func commandToken(s string) bool {
	return s != "" && !strings.ContainsAny(s, `/\`) && strings.IndexFunc(s, unicode.IsSpace) < 0 && strings.IndexFunc(s, unicode.IsControl) < 0
}

// PublicCommands is also used for live notifications. Never accept a second
// token (arguments belong to the user) or provider paths as identifiers.
func PublicCommands(items []Command) []Command {
	out := make([]Command, 0, len(items))
	for _, item := range items {
		if !commandToken(item.Name) || AccountOperation(item.Name) {
			continue
		}
		if item.Invocation == "" {
			item.Invocation = "/" + item.Name
		}
		if !strings.HasPrefix(item.Invocation, "/") || !commandToken(item.Invocation[1:]) || AccountOperation(item.Invocation) {
			continue
		}
		if !commandToken(item.QualifiedName) {
			item.QualifiedName = ""
		}
		if !commandToken(item.Scope) {
			item.Scope = ""
		}
		if !commandToken(item.Source) {
			item.Source = "runtime"
		}
		if !commandToken(item.ID) {
			key := item.QualifiedName
			if key == "" {
				key = item.Invocation[1:]
			}
			item.ID = item.Source + ":" + key
		}
		var aliases []string
		for _, alias := range item.Aliases {
			if commandToken(alias) && !AccountOperation(alias) {
				aliases = append(aliases, alias)
			}
		}
		item.Aliases = aliases
		out = append(out, item)
	}
	return out
}
