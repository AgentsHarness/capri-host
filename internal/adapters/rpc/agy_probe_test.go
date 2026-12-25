package rpc

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type agyProbeFixture struct {
	driver   *Driver
	src      protocol.HistorySource
	base     string
	nativeID string
	cwd      string
}

func newAGYProbeFixture(t *testing.T) agyProbeFixture {
	t.Helper()
	const nativeID = "7507885a-a365-49af-a57e-452480fd35be"
	home, cwd := t.TempDir(), t.TempDir()
	t.Setenv("USERPROFILE", home)
	base := filepath.Join(home, ".gemini", "antigravity-cli")
	driver := &Driver{Kind: "agy", Bin: "never-launch", Env: []string{"HOME=" + home}}
	src := protocol.HistorySource{ID: driver.ArchiveID(nativeID), NativeID: nativeID, Cwd: cwd}
	uri := url.URL{Scheme: "file", Path: "/" + strings.TrimPrefix(filepath.ToSlash(cwd), "/")}
	uris, _ := json.Marshal([]string{uri.String()})
	run := fixtureDB(t, filepath.Join(base, "conversation_summaries.db"))
	run(`CREATE TABLE conversation_summaries(conversation_id,workspace_uris,title,preview,last_modified_time,step_count,parent_conversation_id,nesting_depth,app_data_dir,status,not_fully_idle,killed,agent_name)`)
	run(`INSERT INTO conversation_summaries VALUES(?,?,'title','example',datetime('now'),2,'',0,'antigravity-cli','CASCADE_RUN_STATUS_IDLE',0,0,'self')`, nativeID, string(uris))
	if err := os.MkdirAll(filepath.Join(base, "brain", nativeID, ".system_generated"), 0700); err != nil {
		t.Fatal(err)
	}
	return agyProbeFixture{
		driver:   driver,
		src:      src,
		base:     base,
		nativeID: nativeID,
		cwd:      cwd,
	}
}

func (f agyProbeFixture) sysPath(rel string) string {
	return filepath.Join(f.base, "brain", f.nativeID, ".system_generated", rel)
}

func (f agyProbeFixture) write(t *testing.T, rel, content string) string {
	t.Helper()
	p := f.sysPath(rel)
	if err := os.MkdirAll(filepath.Dir(p), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
	return p
}

func stubAGYProbeOpenLogs(t *testing.T, fn func(context.Context, []string) (map[string]agyLogHolder, error)) {
	t.Helper()
	prev := agyProbeOpenLogs
	agyProbeOpenLogs = fn
	t.Cleanup(func() { agyProbeOpenLogs = prev })
}

func TestAGYProbeLiveAndEnrichment(t *testing.T) {
	fx := newAGYProbeFixture(t)
	ctx := t.Context()

	// No tasks directory yet: complete empty snapshot without probing lsof.
	called := false
	stubAGYProbeOpenLogs(t, func(context.Context, []string) (map[string]agyLogHolder, error) {
		called = true
		return nil, errors.New("should not be called")
	})
	rows, err := fx.driver.ActivityProbe(ctx, fx.src)
	if err != nil || rows.Partial || len(rows.Items) != 0 || called {
		t.Fatalf("empty tasks dir: rows=%+v err=%v called=%v", rows, err, called)
	}

	// Create three task logs; two live (one with transcript label, one fallback), one closed.
	log2 := fx.write(t, "tasks/task-2.log", "running tests\n")
	log10 := fx.write(t, "tasks/task-10.log", "sleeping\n")
	fx.write(t, "tasks/task-5.log", "finished\n")
	task2ID := fx.nativeID + "/task-2"
	task10ID := fx.nativeID + "/task-10"
	fx.write(t, "logs/transcript.jsonl",
		`{"step_index":2,"type":"GENERIC","content":"Tool is running as a background task with task id: `+task2ID+`\nTask Description: go test ./...\nTask logs are available at: ignored"}`+"\n",
	)

	stubAGYProbeOpenLogs(t, func(_ context.Context, paths []string) (map[string]agyLogHolder, error) {
		if len(paths) != 3 {
			t.Fatalf("expected 3 candidate paths, got %d: %v", len(paths), paths)
		}
		return map[string]agyLogHolder{
			log2:  {PID: 101, Command: "go"},
			log10: {PID: 202, Command: "sleep"},
		}, nil
	})

	rows, err = fx.driver.ActivityProbe(ctx, fx.src)
	if err != nil {
		t.Fatalf("ActivityProbe failed: %v", err)
	}
	if rows.Partial {
		t.Fatalf("expected complete snapshot, got partial")
	}
	want := []capri.ActivityProcess{
		{TaskID: task10ID, PID: 202, Command: "sleep", Description: "task-10"},
		{TaskID: task2ID, PID: 101, Command: "go test ./...", Description: ""},
	}
	if len(rows.Items) != len(want) {
		t.Fatalf("got %+v, want %+v", rows.Items, want)
	}
	for i := range want {
		if rows.Items[i] != want[i] {
			t.Fatalf("item[%d] = %+v, want %+v", i, rows.Items[i], want[i])
		}
	}
}

func TestAGYProbeEmptyAndExitCode1(t *testing.T) {
	fx := newAGYProbeFixture(t)
	ctx := t.Context()
	fx.write(t, "tasks/task-1.log", "done\n")

	// Mocked empty result.
	stubAGYProbeOpenLogs(t, func(context.Context, []string) (map[string]agyLogHolder, error) {
		return map[string]agyLogHolder{}, nil
	})
	rows, err := fx.driver.ActivityProbe(ctx, fx.src)
	if err != nil || rows.Partial || len(rows.Items) != 0 {
		t.Fatalf("expected complete empty rows, got rows=%+v err=%v", rows, err)
	}

	if runtime.GOOS == "windows" {
		return
	}

	// Real defaultAGYProbeOpenLogs with fake lsof exiting 1 (no open files).
	binDir := t.TempDir()
	fakeLsof := filepath.Join(binDir, "lsof")
	if err := os.WriteFile(fakeLsof, []byte("#!/bin/sh\nexit 1\n"), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", binDir)
	stubAGYProbeOpenLogs(t, defaultAGYProbeOpenLogs)

	rows, err = fx.driver.ActivityProbe(ctx, fx.src)
	if err != nil || rows.Partial || len(rows.Items) != 0 {
		t.Fatalf("lsof exit 1: expected complete empty rows, got rows=%+v err=%v", rows, err)
	}

	// Fake lsof exiting 2 (unexpected failure) must return error.
	if err := os.WriteFile(fakeLsof, []byte("#!/bin/sh\nexit 2\n"), 0700); err != nil {
		t.Fatal(err)
	}
	if _, err := fx.driver.ActivityProbe(ctx, fx.src); err == nil || errors.Is(err, protocol.ErrUnsupported) {
		t.Fatalf("lsof exit 2: expected real error, got %v", err)
	}

	// Fake lsof printing a canonicalized open file row matches back to the task.
	script := "#!/bin/sh\n" +
		"echo 'COMMAND PID USER FD TYPE DEVICE SIZE/OFF NODE NAME'\n" +
		"for arg in \"$@\"; do\n" +
		"  [ \"$arg\" = \"--\" ] && continue\n" +
		"  echo \"sleep 4321 user 1w REG 1,15 0 999 $arg\"\n" +
		"done\n"
	if err := os.WriteFile(fakeLsof, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	rows, err = fx.driver.ActivityProbe(ctx, fx.src)
	if err != nil || rows.Partial || len(rows.Items) != 1 {
		t.Fatalf("fake lsof live row: rows=%+v err=%v", rows, err)
	}
	want := capri.ActivityProcess{TaskID: fx.nativeID + "/task-1", PID: 4321, Command: "sleep", Description: "task-1"}
	if rows.Items[0] != want {
		t.Fatalf("fake lsof live row: got %+v, want %+v", rows.Items[0], want)
	}
}

func TestAGYProbeMissingLsof(t *testing.T) {
	fx := newAGYProbeFixture(t)
	ctx := t.Context()
	fx.write(t, "tasks/task-1.log", "running\n")

	// Injectable path (cross-platform).
	stubAGYProbeOpenLogs(t, func(context.Context, []string) (map[string]agyLogHolder, error) {
		return nil, protocol.ErrUnsupported
	})
	if _, err := fx.driver.ActivityProbe(ctx, fx.src); !errors.Is(err, protocol.ErrUnsupported) {
		t.Fatalf("stubbed ErrUnsupported: got %v, want ErrUnsupported", err)
	}

	if runtime.GOOS == "windows" {
		return
	}

	// Real exec.ErrNotFound via empty PATH.
	t.Setenv("PATH", t.TempDir())
	stubAGYProbeOpenLogs(t, defaultAGYProbeOpenLogs)
	if _, err := fx.driver.ActivityProbe(ctx, fx.src); !errors.Is(err, protocol.ErrUnsupported) {
		t.Fatalf("missing lsof: got %v, want ErrUnsupported", err)
	}
}

func TestAGYProbeSecurityAndFiltering(t *testing.T) {
	fx := newAGYProbeFixture(t)
	ctx := t.Context()

	validLog := fx.write(t, "tasks/task-3.log", "ok\n")
	fx.write(t, "tasks/notes.txt", "ignore\n")
	fx.write(t, "tasks/task-abc.log", "ignore\n")
	fx.write(t, "tasks/task-.log", "ignore\n")
	if err := os.MkdirAll(fx.sysPath("tasks/task-6.log"), 0700); err != nil {
		t.Fatal(err)
	}

	outside := filepath.Join(t.TempDir(), "secret.log")
	if err := os.WriteFile(outside, []byte("secret"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, fx.sysPath("tasks/task-4.log")); err != nil {
		t.Skipf("symlink unsupported: %v", err)
	}
	if err := os.Symlink(validLog, fx.sysPath("tasks/task-5.log")); err != nil {
		t.Fatal(err)
	}

	var probed []string
	stubAGYProbeOpenLogs(t, func(_ context.Context, paths []string) (map[string]agyLogHolder, error) {
		probed = append([]string(nil), paths...)
		return map[string]agyLogHolder{
			validLog: {PID: 303, Command: "bash"},
		}, nil
	})

	rows, err := fx.driver.ActivityProbe(ctx, fx.src)
	if err != nil {
		t.Fatalf("ActivityProbe failed: %v", err)
	}
	if rows.Partial || len(probed) != 1 || probed[0] != validLog {
		t.Fatalf("expected only valid regular log probed, partial=%v probed=%v", rows.Partial, probed)
	}
	if len(rows.Items) != 1 || rows.Items[0].TaskID != fx.nativeID+"/task-3" || rows.Items[0].PID != 303 {
		t.Fatalf("unexpected items: %+v", rows.Items)
	}

	// Wrong workspace must be rejected with ErrConflict.
	foreign := fx.src
	foreign.Cwd = t.TempDir()
	if _, err := fx.driver.ActivityProbe(ctx, foreign); !errors.Is(err, protocol.ErrConflict) {
		t.Fatalf("foreign cwd: got %v, want ErrConflict", err)
	}

	// Invalid source fields must be rejected with ErrInvalid.
	badID := fx.src
	badID.NativeID = "../escape"
	if _, err := fx.driver.ActivityProbe(ctx, badID); !errors.Is(err, protocol.ErrInvalid) {
		t.Fatalf("bad native ID: got %v, want ErrInvalid", err)
	}
	relCwd := fx.src
	relCwd.Cwd = "relative/path"
	if _, err := fx.driver.ActivityProbe(ctx, relCwd); !errors.Is(err, protocol.ErrInvalid) {
		t.Fatalf("relative cwd: got %v, want ErrInvalid", err)
	}

	// Symlinked tasks directory itself must be rejected without following.
	fxSym := newAGYProbeFixture(t)
	outsideDir := t.TempDir()
	if err := os.Symlink(outsideDir, fxSym.sysPath("tasks")); err != nil {
		t.Fatal(err)
	}
	if _, err := fxSym.driver.ActivityProbe(ctx, fxSym.src); !errors.Is(err, protocol.ErrInvalid) {
		t.Fatalf("symlinked tasks dir: got %v, want ErrInvalid", err)
	}
}

func TestAGYProbeNonAGYDriverUnsupported(t *testing.T) {
	ctx := t.Context()
	src := protocol.HistorySource{
		ID:       "sess-1",
		NativeID: "7507885a-a365-49af-a57e-452480fd35be",
		Cwd:      t.TempDir(),
	}
	for _, kind := range []string{"dsh", "codex", ""} {
		d := &Driver{Kind: kind}
		if _, err := d.ActivityProbe(ctx, src); !errors.Is(err, protocol.ErrUnsupported) {
			t.Fatalf("kind=%q: got %v, want ErrUnsupported", kind, err)
		}
	}
}

func TestAGYProbeParseLsofOutput(t *testing.T) {
	raw := strings.Join([]string{
		"COMMAND     PID  USER   FD   TYPE DEVICE SIZE/OFF     NODE NAME",
		"sleep     12345 benin    1w   REG   1,15        0 12345678 /tmp/agy/tasks/task-1.log",
		"sleep     12345 benin    2w   REG   1,15        0 12345678 /tmp/agy/tasks/task-1.log",
		"child     99999 benin    1w   REG   1,15        0 12345678 /tmp/agy/tasks/task-1.log",
		"node       4242 benin    3w   REG   1,15     1024 87654321 /tmp/my workspace/agy tasks/task-2.log\r",
		"python3    5555 benin    4w   REG   1,15       10 11111111 /tmp/two  spaces/task-3.log",
		"short line only four",
		"badpid      abc benin    1w   REG   1,15        0 22222222 /tmp/agy/tasks/task-4.log",
		"zeropid       0 benin    1w   REG   1,15        0 33333333 /tmp/agy/tasks/task-5.log",
		"",
	}, "\n")

	got := parseAGYLsofOutput(raw)
	want := map[string]agyLogHolder{
		agyCanonPath("/tmp/agy/tasks/task-1.log"):              {PID: 12345, Command: "sleep"},
		agyCanonPath("/tmp/my workspace/agy tasks/task-2.log"): {PID: 4242, Command: "node"},
		agyCanonPath("/tmp/two  spaces/task-3.log"):            {PID: 5555, Command: "python3"},
	}
	if len(got) != len(want) {
		t.Fatalf("got %d entries (%+v), want %d (%+v)", len(got), got, len(want), want)
	}
	for k, w := range want {
		if got[k] != w {
			t.Fatalf("path %q: got %+v, want %+v", k, got[k], w)
		}
	}
}
