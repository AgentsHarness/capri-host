package update

import (
	"strings"
	"unicode"

	"github.com/AgentsHarness/capri-host/internal/config"
)

// GitHub uses HTTPS for both release metadata and downloads. Windows can
// specify one proxy for all protocols or a list like http=a:80;https=b:8080.
func withWindowsProxy(cfg config.Config, servers, bypass string) config.Config {
	separator := func(r rune) bool { return r == ';' || unicode.IsSpace(r) }
	proxies := make(map[string]string)
	for _, entry := range strings.FieldsFunc(servers, separator) {
		protocol, address, scoped := strings.Cut(entry, "=")
		if !scoped {
			protocol, address = "", entry
		}
		proxies[strings.ToLower(protocol)] = address
	}
	for _, candidate := range []struct{ protocol, scheme string }{
		{"https", "http"}, {"", "http"}, {"http", "http"}, {"socks", "socks5"},
	} {
		address := proxies[candidate.protocol]
		if address == "" {
			continue
		}
		if !strings.Contains(address, "://") {
			address = candidate.scheme + "://" + address
		}
		cfg.Proxy = address
		if cfg.NoProxy == "" {
			cfg.NoProxy = strings.Join(strings.FieldsFunc(bypass, separator), ",")
		}
		break
	}
	return cfg
}
