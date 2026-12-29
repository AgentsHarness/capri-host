package stdio

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"slices"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/procattr"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

// Positional rejects values that a CLI could parse as additional switches.
func Positional(value string) bool {
	return strings.TrimSpace(value) != "" && !strings.HasPrefix(value, "-") && !strings.ContainsRune(value, 0)
}

type commandOutput struct {
	data      bytes.Buffer
	truncated bool
}

func (out *commandOutput) Write(b []byte) (int, error) {
	const limit = 4 << 20
	n := min(len(b), limit-out.data.Len())
	_, _ = out.data.Write(b[:n])
	out.truncated = out.truncated || n < len(b)
	return len(b), nil
}

// RunCommand is only for driver-built argv, never a shell or a browser-supplied
// argument array. Keep stdout separate so warnings cannot corrupt JSON output.
func RunCommand(ctx context.Context, bin string, env []string, cwd string, args ...string) (any, error) {
	if bin == "" || len(args) == 0 {
		return nil, protocol.ErrUnsupported
	}
	cmd := exec.CommandContext(ctx, bin, args...)
	cmd.Dir = cwd
	cmd.Env = append(cmd.Environ(), env...)
	cmd.WaitDelay = 2 * time.Second
	procattr.HideConsole(cmd)
	var stdout, stderr commandOutput
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if msg := strings.TrimSpace(stderr.data.String()); msg != "" {
			return nil, fmt.Errorf("%w: %.2000s", err, RedactText(msg))
		}
		if msg := strings.TrimSpace(stdout.data.String()); msg != "" {
			return nil, fmt.Errorf("%w: %.2000s", err, RedactText(msg))
		}
		return nil, err
	}
	if stdout.truncated {
		return nil, errors.New("命令输出超过 4 MiB，请缩小查询范围或导出到文件")
	}
	var decoded any
	if (slices.Contains(args, "--json") || slices.Contains(args, "--output-format=json")) && json.Unmarshal(stdout.data.Bytes(), &decoded) == nil {
		return decoded, nil
	}
	return strings.TrimSpace(stdout.data.String()), nil
}
