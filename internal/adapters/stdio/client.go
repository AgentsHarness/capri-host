package stdio

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/AgentsHarness/capri-host/internal/procattr"
)

type Object = map[string]any

// Rejection is an explicit negative RPC reply. A transport error has no
// such guarantee and a caller must not assume that the write was rejected.
type Rejection struct {
	Code    int
	Message string
}

func (e *Rejection) Error() string { return e.Message }

func Text(value any) string { text, _ := value.(string); return text }
func Map(value any) Object  { obj, _ := value.(Object); return obj }
func List(value any) []any  { list, _ := value.([]any); return list }

func Find(bin string) string {
	if bin == "" {
		return ""
	}
	if path, err := exec.LookPath(bin); err == nil {
		return path
	}
	if filepath.Base(bin) != bin {
		return ""
	}
	home, _ := os.UserHomeDir()
	for _, dir := range []string{filepath.Join(home, ".asdf", "shims"), filepath.Join(home, ".local", "bin"), filepath.Join(home, ".npm-global", "bin"), "/opt/homebrew/bin", "/usr/local/bin"} {
		if path, err := exec.LookPath(filepath.Join(dir, bin)); err == nil {
			return path
		}
	}
	return ""
}

type Client struct {
	cmd       *exec.Cmd
	in        io.WriteCloser
	done      chan struct{}
	writeSlot chan struct{}
	waiters   sync.Map
	sequence  atomic.Uint64
	closeOnce sync.Once
}

func WithBinPath(bin string, env []string) []string {
	path := filepath.Dir(bin) + string(os.PathListSeparator) + os.Getenv("PATH")
	return append([]string{"PATH=" + path}, env...)
}

func Spawn(bin, cwd string, env, args []string, handle func(*Client, Object)) (*Client, error) {
	if bin == "" {
		return nil, errors.New("未找到 Agent 可执行文件")
	}
	cmd := exec.Command(bin, args...)
	procattr.HideConsole(cmd)
	cmd.Dir = cwd
	cmd.Env = append(os.Environ(), WithBinPath(bin, env)...)
	in, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		in.Close()
		return nil, err
	}
	if err = cmd.Start(); err != nil {
		in.Close()
		out.Close()
		return nil, err
	}
	client := &Client{cmd: cmd, in: in, done: make(chan struct{}), writeSlot: make(chan struct{}, 1)}
	go func() {
		defer close(client.done)
		scanner := bufio.NewScanner(out)
		scanner.Buffer(make([]byte, 65536), 64<<20)
		for scanner.Scan() {
			var frame Object
			if json.Unmarshal(scanner.Bytes(), &frame) != nil {
				continue
			}
			_, hasResult := frame["result"]
			if frame["type"] == "response" || frame["method"] == nil && frame["id"] != nil && (hasResult || frame["error"] != nil) {
				if receiver, ok := client.waiters.LoadAndDelete(fmt.Sprint(frame["id"])); ok {
					receiver.(chan Object) <- frame
				}
				continue
			}
			handle(client, frame)
		}
		if scanner.Err() != nil {
			cmd.Process.Kill()
		}
		cmd.Wait()
	}()
	return client, nil
}

func (client *Client) Done() <-chan struct{} { return client.done }

func (client *Client) AgentPID() int {
	select {
	case <-client.done:
		return 0
	default:
		return client.cmd.Process.Pid
	}
}

func (client *Client) Close() {
	client.closeOnce.Do(func() {
		client.in.Close()
		select {
		case <-client.done:
		case <-time.After(2 * time.Second):
			client.cmd.Process.Kill()
			<-client.done
		}
	})
}

func (client *Client) Send(frame Object) error {
	return client.send(context.Background(), frame)
}

func (client *Client) send(ctx context.Context, frame Object) error {
	select {
	case client.writeSlot <- struct{}{}:
		defer func() { <-client.writeSlot }()
	case <-ctx.Done():
		return ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// Multiple sessions share stdin. Let an in-flight frame finish when a
	// browser drops a poll. Only tear down the pipe if the write stays stuck.
	written := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		select {
		case <-written:
		case <-time.After(2 * time.Second):
			client.in.Close()
		}
	})
	defer stop()
	defer close(written)
	return json.NewEncoder(client.in).Encode(frame)
}

func (client *Client) Call(ctx context.Context, frame Object) (Object, error) {
	wait, err := client.BeginCall(ctx, frame)
	if err != nil {
		return nil, err
	}
	return wait(ctx)
}

// BeginCall writes the command before returning so a subsequent cancellation
// cannot overtake it. The caller must invoke wait exactly once.
func (client *Client) BeginCall(ctx context.Context, frame Object) (wait func(context.Context) (Object, error), err error) {
	return client.BeginTrackedCall(ctx, frame, nil)
}

// Bind a stream to its generated ID before the first notification can arrive.
func (client *Client) BeginTrackedCall(ctx context.Context, frame Object, bind func(string)) (wait func(context.Context) (Object, error), err error) {
	id := "capri-" + strconv.FormatUint(client.sequence.Add(1), 10)
	frame["id"] = id
	inbox := make(chan Object, 1)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	client.waiters.Store(id, inbox)
	if bind != nil {
		bind(id)
	}
	err = client.send(ctx, frame)
	if err != nil {
		client.waiters.Delete(id)
		return nil, err
	}
	return func(ctx context.Context) (Object, error) {
		defer client.waiters.Delete(id)
		select {
		case reply := <-inbox:
			if reply["success"] == false || reply["error"] != nil {
				message := Text(reply["error"])
				if message == "" {
					message = Text(Map(reply["error"])["message"])
				}
				if strings.TrimSpace(message) == "" {
					message = "Agent 拒绝了请求"
				}
				code, _ := Map(reply["error"])["code"].(float64)
				return nil, &Rejection{Message: message, Code: int(code)}
			}
			if reply["type"] == "response" {
				return Map(reply["data"]), nil
			}
			return Map(reply["result"]), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-client.done:
			return nil, errors.New("Agent 已退出，请检查可执行路径和运行环境")
		}
	}, nil
}
