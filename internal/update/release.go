// Package update prepares the complete desktop application shipped in Releases.
package update

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/config"
)

const (
	latestURL   = "https://api.github.com/repos/AgentsHarness/capri-host/releases/latest"
	downloadURL = "https://github.com/AgentsHarness/capri-host/releases/download/"
	maxArchive  = 256 << 20
)

type release struct {
	Tag        string `json:"tag_name"`
	Prerelease bool   `json:"prerelease"`
	Draft      bool   `json:"draft"`
	Assets     []struct {
		Name   string `json:"name"`
		Digest string `json:"digest"`
		Size   int64  `json:"size"`
	} `json:"assets"`
}

type Package struct {
	Version      string
	name, digest string
	size         int64
}

func parseVersion(tag string) ([]int, error) {
	parts := strings.Split(strings.TrimPrefix(tag, "v"), ".")
	var numbers []int
	for _, part := range parts {
		n, err := strconv.Atoi(part)
		if err != nil || n < 0 || strconv.Itoa(n) != part || len(parts) != 3 {
			return nil, fmt.Errorf("无法识别正式版版本号 %q", tag)
		}
		numbers = append(numbers, n)
	}
	return numbers, nil
}

func (r release) selectPackage(current, platform string) (Package, error) {
	if r.Draft || r.Prerelease {
		return Package{}, errors.New("未找到正式版")
	}
	latest, err := parseVersion(r.Tag)
	if err != nil {
		return Package{}, err
	}
	if !strings.HasPrefix(current, "dev") {
		installed, err := parseVersion(current)
		if err != nil {
			return Package{}, err
		}
		if slices.Compare(latest, installed) <= 0 {
			return Package{}, nil
		}
	}
	name := "Capri-" + r.Tag + "-" + platform + ".zip"
	for _, a := range r.Assets {
		if a.Name != name {
			continue
		}
		digest, ok := strings.CutPrefix(a.Digest, "sha256:")
		raw, err := hex.DecodeString(digest)
		if !ok || err != nil || len(raw) != sha256.Size || a.Size <= 0 || a.Size > maxArchive {
			return Package{}, fmt.Errorf("%s 缺少有效的大小或 SHA-256 校验值", name)
		}
		return Package{Version: r.Tag, name: name, digest: strings.ToLower(digest), size: a.Size}, nil
	}
	return Package{}, fmt.Errorf("Release 缺少 %s", name)
}

func get(url string, timeout time.Duration) (io.ReadCloser, error) {
	client := &http.Client{Timeout: timeout}
	resp, err := client.Get(url)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		return nil, fmt.Errorf("GitHub 返回 %s", resp.Status)
	}
	return resp.Body, nil
}

func check(current string) (Package, error) {
	var platform string
	switch runtime.GOOS {
	case "darwin":
		platform = "macos"
	case "windows":
		platform = "windows-" + runtime.GOARCH
	default:
		return Package{}, errors.New("当前平台不支持托盘更新")
	}
	body, err := get(latestURL, 25*time.Second)
	if err != nil {
		return Package{}, err
	}
	defer body.Close()
	var r release
	if err := json.NewDecoder(io.LimitReader(body, 2<<20)).Decode(&r); err != nil {
		return Package{}, err
	}
	return r.selectPackage(current, platform)
}

// Run in the short-lived update process, so the proxy never leaks into
// agents or overrides the Host's separate Hub proxy preference.
func Run(current string, args []string) (string, error) {
	config.Load().WithSystemProxy().ApplyProxyEnv()
	pkg, err := check(current)
	if err != nil {
		return "", err
	}
	if len(args) == 0 {
		return pkg.Version, nil
	}
	if len(args) != 2 || pkg.Version == "" || args[0] != pkg.Version {
		return "", errors.New("发布版本已变化，请重新检查更新")
	}
	return pkg.download(args[1])
}

func (p Package) download(parent string) (string, error) {
	file, err := os.CreateTemp("", "Capri-*.zip")
	if err != nil {
		return "", err
	}
	defer os.Remove(file.Name())
	body, err := get(downloadURL+p.Version+"/"+p.name, 10*time.Minute)
	if err != nil {
		file.Close()
		return "", err
	}
	defer body.Close()
	if err := errors.Join(p.verify(file, body), file.Close()); err != nil {
		return "", err
	}
	return unpack(file.Name(), parent, runtime.GOOS)
}

func (p Package) verify(dst io.Writer, body io.Reader) error {
	hash := sha256.New()
	n, err := io.Copy(io.MultiWriter(dst, hash), io.LimitReader(body, p.size+1))
	if err != nil {
		return err
	}
	if n != p.size || hex.EncodeToString(hash.Sum(nil)) != p.digest {
		return errors.New("更新包大小或 SHA-256 校验失败")
	}
	return nil
}
