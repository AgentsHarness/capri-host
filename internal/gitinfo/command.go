package gitinfo

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/procattr"
)

// Keep draining output after reaching the limit. Killing a write on a full
// pipe could leave its outcome unknown or interrupt Git's lock cleanup.
type boundedBuffer struct {
	buf       bytes.Buffer
	remaining int
	truncated bool
}

func (b *boundedBuffer) Write(p []byte) (int, error) {
	n := min(b.remaining, len(p))
	b.buf.Write(p[:n])
	b.remaining -= n
	b.truncated = b.truncated || n < len(p)
	return len(p), nil
}

// Run strips inherited Git targets (e.g. a parent hook's GIT_INDEX_FILE).
// Only explicit remote commands may contact a transport. Writes use the
// owner's Git identity and credential configuration.
func Run(ctx context.Context, dir string, limit int, input []byte, write, remote bool, args ...string) ([]byte, bool, error) {
	if dir == "" {
		return nil, false, errors.New("需要工作目录")
	}
	flags := []string{"--no-pager", "--no-optional-locks", "--literal-pathspecs", "-c", "core.fsmonitor=false", "-c", "core.untrackedCache=false", "-c", "core.quotePath=false"}
	cmd := exec.CommandContext(ctx, "git", append(flags, args...)...)
	cmd.Dir = dir
	for _, kv := range os.Environ() {
		if !strings.HasPrefix(strings.ToUpper(kv), "GIT_") {
			cmd.Env = append(cmd.Env, kv)
		}
	}
	cmd.Env = append(cmd.Env, "GIT_NO_LAZY_FETCH=1", "GIT_TERMINAL_PROMPT=0", "GIT_EDITOR=true", "LC_ALL=C")
	if !remote {
		cmd.Env = append(cmd.Env, "GIT_ALLOW_PROTOCOL=")
	}
	if !write {
		cmd.Env = append(cmd.Env, "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL="+os.DevNull)
	}
	procattr.HideConsole(cmd)
	cmd.WaitDelay = 250 * time.Millisecond
	stdout, stderr := &boundedBuffer{remaining: limit}, &boundedBuffer{remaining: 8192}
	cmd.Stdout, cmd.Stderr = stdout, stderr
	cmd.Stdin = bytes.NewReader(input)
	err := cmd.Run()
	if ctx.Err() != nil {
		return nil, false, ctx.Err()
	}
	if err != nil && stderr.buf.Len() > 0 {
		err = fmt.Errorf("%w: %s", err, strings.TrimSpace(stderr.buf.String()))
	}
	return stdout.buf.Bytes(), stdout.truncated, err
}
