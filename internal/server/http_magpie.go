package server

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// A Host chooses its own gateway. Never forward Capri credentials or let a
// caller supply a URL, headers, or a Magpie path through the relay.
var magpieClient = &http.Client{
	Transport:     &http.Transport{IdleConnTimeout: 30 * time.Second},
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	Timeout:       10 * time.Second,
}

func magpieBase() (string, error) {
	if override := strings.TrimSpace(os.Getenv("CAPRI_MAGPIE_URL")); override != "" {
		u, err := url.Parse(override)
		if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Scheme != "http" && u.Scheme != "https") {
			return "", errors.New("Host 的 CAPRI_MAGPIE_URL 无效")
		}
		return strings.TrimSuffix(strings.TrimRight(u.String(), "/"), "/v1"), nil
	}
	// The desktop app writes the listening address here, often as [::]:port.
	// Use only the port, even if the local file contains a remote host name.
	port := "3425"
	if home, err := os.UserHomeDir(); err == nil {
		var gateway struct{ Addr string }
		raw, err := os.ReadFile(filepath.Join(home, ".config", "magpie", "gateway.json"))
		if err == nil && json.Unmarshal(raw, &gateway) == nil {
			_, value, err := net.SplitHostPort(gateway.Addr)
			number, parseErr := strconv.ParseUint(value, 10, 16)
			if err == nil && parseErr == nil && number > 0 {
				port = value
			}
		}
	}
	return "http://127.0.0.1:" + port, nil
}

func magpieGet(ctx context.Context, endpoint string, target any) string {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return "Magpie 地址无效"
	}
	req.Header.Set("Accept", "application/json")
	if token := strings.TrimSpace(os.Getenv("CAPRI_MAGPIE_TOKEN")); token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	res, err := magpieClient.Do(req)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return "读取 Magpie 超时"
		}
		return "无法连接 Magpie，请检查当前 Host 上的网关是否已启动。"
	}
	defer res.Body.Close()
	if res.StatusCode == http.StatusUnauthorized || res.StatusCode == http.StatusForbidden {
		return "Magpie 拒绝访问，请检查 Host 的 CAPRI_MAGPIE_TOKEN。"
	}
	if res.StatusCode != http.StatusOK {
		return "Magpie 返回 HTTP " + strconv.Itoa(res.StatusCode)
	}
	const maxBytes = 8 << 20
	raw, err := io.ReadAll(io.LimitReader(res.Body, maxBytes+1))
	if err != nil || len(raw) > maxBytes || json.Unmarshal(raw, target) != nil {
		return "Magpie 返回的数据格式异常"
	}
	return ""
}

func (s *Server) handleMagpieUsage(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	query, queryErr := url.ParseQuery(r.URL.RawQuery)
	period, ok := capri.ParseMagpiePeriod(query["period"])
	if queryErr != nil || !ok {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "用量周期无效"})
		return
	}
	base, err := magpieBase()
	if err != nil {
		writeJSON(w, 503, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	out := capri.MagpieSnapshot{HostID: s.cfg.HostID, Quotas: []capri.MagpieQuota{}}
	// Magpie names the same identity "user" on quotas and "account" on
	// usage. Join them here so the browser never needs either identifier.
	type identity struct{ provider, user string }
	positions := make(map[identity]int)
	var usage struct {
		capri.MagpieUsage
		Accounts []struct {
			capri.MagpieTotals
			Provider, Account string
		}
	}
	var agyRow *capri.MagpieQuota
	var group sync.WaitGroup
	if bin := stdio.Find(s.cfg.AGYBin); bin != "" {
		group.Go(func() {
			agyRow = s.agyQuota.get(r.Context(), bin, s.cfg.AgentEnv())
		})
	}
	group.Go(func() {
		var reply struct {
			Data []struct {
				capri.MagpieQuota
				User  string
				Error json.RawMessage
			}
		}
		out.QuotaError = magpieGet(r.Context(), base+"/v1/magpie/quotas", &reply)
		if out.QuotaError != "" {
			return
		}
		if reply.Data == nil {
			out.QuotaError = "Magpie 额度数据缺失"
			return
		}
		for _, row := range reply.Data {
			if row.Provider == "" {
				continue
			}
			quota := row.MagpieQuota
			quota.Usage = nil
			if row.User != "" {
				key := identity{row.Provider, row.User}
				if _, duplicate := positions[key]; duplicate {
					positions[key] = -1
				} else {
					positions[key] = len(out.Quotas)
				}
			}
			if quota.Alias == "" && row.User != "" {
				name, _, _ := strings.Cut(row.User, "@")
				if chars := []rune(name); len(chars) > 1 {
					quota.Alias = string(chars[0]) + "…" + string(chars[len(chars)-1])
				}
			}
			quota.Unavailable = len(row.Error) > 0 && string(row.Error) != "null" && string(row.Error) != `""`
			out.Quotas = append(out.Quotas, quota)
		}
	})
	group.Go(func() {
		out.UsageError = magpieGet(r.Context(), base+"/v1/magpie/usage?period="+period, &usage)
		if out.UsageError != "" {
			return
		}
		if usage.Period != period {
			out.UsageError = "Magpie 返回的用量周期不匹配"
			return
		}
		out.Usage = &usage.MagpieUsage
	})
	group.Wait()
	if r.Context().Err() != nil {
		return
	}
	if out.UsageError != "" && out.QuotaError != "" && agyRow == nil {
		writeJSON(w, 502, map[string]any{"ok": false, "error": out.QuotaError})
		return
	}
	if out.Usage != nil {
		for _, row := range usage.Accounts {
			key := identity{row.Provider, row.Account}
			index, found := positions[key]
			if !found || index < 0 {
				continue
			}
			quota := &out.Quotas[index]
			if quota.Usage != nil {
				// An ambiguous match must not display another account's totals.
				quota.Usage = nil
				delete(positions, key)
				continue
			}
			quota.Usage = &row.MagpieTotals
		}
	}
	if agyRow != nil {
		out.Quotas = append(out.Quotas, *agyRow)
	}
	writeJSON(w, 200, out)
}
