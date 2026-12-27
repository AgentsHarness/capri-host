//go:build !windows

package update

import "github.com/AgentsHarness/capri-host/internal/config"

func proxyConfig() config.Config {
	return config.Load().WithSystemProxy()
}
