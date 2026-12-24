package main

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

const (
	runScriptReadyTimeout = 120 * time.Second // covers a cold go build
	runScriptExitTimeout  = 60 * time.Second
	runScriptKillTimeout  = 10 * time.Second
)

// lockedBuffer collects process output written from several goroutines.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// runScript is a ./run.sh wrapper started in its own process group. The build and relay children
// stay in that group, so cleanup can kill the whole tree even when a test fails early.
type runScript struct {
	cmd    *exec.Cmd
	out    lockedBuffer
	exited chan struct{} // closed after cmd.Wait returns; err is valid afterwards
	err    error
}

// requireRunScriptTools skips the test when bash or go is unavailable on PATH.
func requireRunScriptTools(t *testing.T) {
	t.Helper()
	for _, tool := range []string{"bash", "go"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("%s not on PATH: %v", tool, err)
		}
	}
}

// startRunScript starts ./run.sh with args. TMPDIR and BTR_TMP_ROOT point at root, so the build
// directory and the relay's storage directory are both created under it. Call t.TempDir for root
// before this, so the process-group kill below runs before the directory is removed.
func startRunScript(t *testing.T, root string, extraEnv []string, args ...string) *runScript {
	t.Helper()
	r := &runScript{exited: make(chan struct{})}
	r.cmd = exec.Command("bash", append([]string{"run.sh"}, args...)...)
	r.cmd.Env = append(append(os.Environ(), "TMPDIR="+root, "BTR_TMP_ROOT="+root), extraEnv...)
	r.cmd.Stdout = &r.out
	r.cmd.Stderr = &r.out
	r.cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := r.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() {
		r.err = r.cmd.Wait()
		close(r.exited)
	}()
	t.Cleanup(func() { r.killGroup(t) })
	return r
}

// killGroup SIGKILLs the wrapper's process group unless the wrapper has been reaped and its output
// pipe closed. This covers test failures that happen before the wrapper exits.
func (r *runScript) killGroup(t *testing.T) {
	t.Helper()
	select {
	case <-r.exited:
		return
	default:
	}
	if err := syscall.Kill(-r.cmd.Process.Pid, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
		t.Errorf("kill run.sh process group: %v", err)
	}
	select {
	case <-r.exited:
	case <-time.After(runScriptKillTimeout):
		t.Errorf("run.sh still running %s after SIGKILL; output:\n%s", runScriptKillTimeout, r.out.String())
	}
}

// waitForOutput polls the output until it contains want. It fails early if run.sh exits first.
func (r *runScript) waitForOutput(t *testing.T, want string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !strings.Contains(r.out.String(), want) {
		select {
		case <-r.exited:
			t.Fatalf("run.sh exited before output contained %q; output:\n%s", want, r.out.String())
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("output did not contain %q within %s; output:\n%s", want, timeout, r.out.String())
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// wait returns the wrapper's exit error (nil on exit status 0) once it exits.
func (r *runScript) wait(t *testing.T, timeout time.Duration) error {
	t.Helper()
	select {
	case <-r.exited:
		return r.err
	case <-time.After(timeout):
		t.Fatalf("run.sh did not exit within %s; output:\n%s", timeout, r.out.String())
		return nil
	}
}

func exitCode(t *testing.T, err error) int {
	t.Helper()
	if err == nil {
		return 0
	}
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) {
		t.Fatalf("run.sh error = %v, want exit status", err)
	}
	return exitErr.ExitCode()
}

// requireRunningDirs checks the two directories that exist while the relay runs: the build
// directory holding the binary, and the relay's storage directory. Both must be under root.
func requireRunningDirs(t *testing.T, root string) {
	t.Helper()
	entries, err := os.ReadDir(root)
	if err != nil {
		t.Fatal(err)
	}
	var builds, storages int
	for _, e := range entries {
		switch {
		case strings.HasPrefix(e.Name(), "btr-go-peer-run."):
			if _, err := os.Stat(filepath.Join(root, e.Name(), "btr-go-peer")); err != nil {
				t.Fatalf("build dir %s has no binary: %v", e.Name(), err)
			}
			builds++
		case strings.HasPrefix(e.Name(), "btr-go-peer-"):
			storages++
		default:
			t.Fatalf("unexpected entry %s under %s", e.Name(), root)
		}
	}
	if builds != 1 || storages != 1 {
		t.Fatalf("under %s while running: %d build dirs and %d storage dirs, want 1 each", root, builds, storages)
	}
}

func TestRunScriptPropagatesChildExitStatusAndCleansDirs(t *testing.T) {
	requireRunScriptTools(t)
	root := t.TempDir()

	r := startRunScript(t, root, nil, "-listen", "localhost:6881", "-api-listen", "127.0.0.1:51414")
	if got := exitCode(t, r.wait(t, runScriptReadyTimeout)); got != 2 {
		t.Fatalf("exit status = %d, want 2 (invalid configuration); output:\n%s", got, r.out.String())
	}
	if !strings.Contains(r.out.String(), `-listen "localhost:6881": host must be an IP literal`) {
		t.Fatalf("output does not report the invalid -listen; output:\n%s", r.out.String())
	}
	requireEmptyDir(t, root)
}

func TestRunScriptForwardsSignalsToRelayAndCleansDirs(t *testing.T) {
	requireRunScriptTools(t)

	for _, sig := range []os.Signal{syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP} {
		t.Run(sig.String(), func(t *testing.T) {
			root := t.TempDir()
			btAddr := freeLoopbackAddr(t)
			apiAddr := freeLoopbackAddr(t)

			r := startRunScript(t, root, nil, "-listen", btAddr, "-api-listen", apiAddr, "-allow", "127.0.0.1/32")
			r.waitForOutput(t, "listening on", runScriptReadyTimeout)
			requireRunningDirs(t, root)

			if err := r.cmd.Process.Signal(sig); err != nil {
				t.Fatal(err)
			}
			if got := exitCode(t, r.wait(t, runScriptExitTimeout)); got != 0 {
				t.Fatalf("exit status = %d, want 0 after clean relay shutdown; output:\n%s", got, r.out.String())
			}
			// The relay logs this only after it receives the forwarded signal.
			if !strings.Contains(r.out.String(), "shutdown requested; closing resources") {
				t.Fatalf("relay did not log shutdown after %v; output:\n%s", sig, r.out.String())
			}
			requireNotListening(t, btAddr)
			requireNotListening(t, apiAddr)
			requireEmptyDir(t, root)
		})
	}
}

func TestRunScriptRemovesDirsWhenBuildFails(t *testing.T) {
	requireRunScriptTools(t)
	root := t.TempDir()

	r := startRunScript(t, root, []string{"GOFLAGS=-mod=bogus"}, "-listen", "127.0.0.1:6881", "-api-listen", "127.0.0.1:51414")
	if got := exitCode(t, r.wait(t, runScriptReadyTimeout)); got != 1 {
		t.Fatalf("exit status = %d, want 1 (build failure); output:\n%s", got, r.out.String())
	}
	if !strings.Contains(r.out.String(), "go build failed") {
		t.Fatalf("output does not report the build failure; output:\n%s", r.out.String())
	}
	requireEmptyDir(t, root)
}
