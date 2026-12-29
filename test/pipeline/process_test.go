package pipeline

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const (
	startLimit = 15 * time.Second

	// stopLimit is above the 3 s the programs take at most to send what is
	// queued and the 2 s they wait for the broker to confirm a close.
	stopLimit = 10 * time.Second
)

// endWithTest makes the kernel end a program when the test process dies. It
// is nil on systems that cannot do it.
var endWithTest *syscall.SysProcAttr

var monitorStarted = regexp.MustCompile(`op=monitor_started addr=(\S+)`)

// process is a running program and what it has logged.
type process struct {
	name   string
	cmd    *exec.Cmd
	exited chan struct{} // closed when the program has ended

	mu     sync.Mutex
	output bytes.Buffer
}

// Write adds to the log. The program writes to it through a pipe.
func (p *process) Write(b []byte) (int, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.output.Write(b)
}

func (p *process) log() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.output.String()
}

func (s *stack) start(t *testing.T, name string, args ...string) *process {
	t.Helper()
	return s.startWith(t, nil, name, args...)
}

// startWith starts a program with env on top of the environment. The end of
// the test kills it when it is still running, and a failed test prints its
// log.
func (s *stack) startWith(t *testing.T, env []string, name string, args ...string) *process {
	t.Helper()
	p := &process{name: name, exited: make(chan struct{})}
	p.cmd = exec.Command(filepath.Join(binDir, name), args...)
	p.cmd.Dir = s.dir
	// The race detector sleeps for a second at the exit by default.
	p.cmd.Env = append(append(os.Environ(), "GORACE=atexit_sleep_ms=0"), env...)
	p.cmd.Stdout, p.cmd.Stderr = p, p
	p.cmd.SysProcAttr = endWithTest
	started := make(chan error)
	go func() {
		defer close(p.exited)
		// Linux sends Pdeathsig when the thread that started the program ends.
		// The lock keeps the thread until Wait has returned.
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		err := p.cmd.Start()
		started <- err
		if err == nil {
			_ = p.cmd.Wait() // the tests read ProcessState
		}
	}()
	require.NoError(t, <-started)
	t.Cleanup(func() {
		_ = p.cmd.Process.Kill()
		<-p.exited
		if t.Failed() {
			t.Logf("log of %s:\n%s", p.name, p.log())
		}
	})
	return p
}

// waitFor calls done until it returns true. A program that ends meanwhile
// fails the test at once.
func (p *process) waitFor(t *testing.T, what string, done func() bool) {
	t.Helper()
	deadline := time.After(startLimit)
	for !done() {
		select {
		case <-p.exited:
			require.FailNow(t, p.name+" ended early", "waiting for %s", what)
		case <-deadline:
			require.FailNow(t, p.name+" is not ready", "waiting for %s", what)
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func (p *process) waitForLog(t *testing.T, text string) {
	t.Helper()
	p.waitFor(t, text, func() bool { return strings.Contains(p.log(), text) })
}

// monitorAddr returns the address the program serves /metrics and /health on.
func (p *process) monitorAddr(t *testing.T) string {
	t.Helper()
	p.waitFor(t, "the monitor", func() bool { return monitorStarted.MatchString(p.log()) })
	return monitorStarted.FindStringSubmatch(p.log())[1]
}

func (p *process) waitForHealth(t *testing.T) {
	t.Helper()
	p.waitForStatus(t, http.StatusOK)
}

// waitForStatus waits until /health answers with the status code want.
func (p *process) waitForStatus(t *testing.T, want int) {
	t.Helper()
	url := "http://" + p.monitorAddr(t) + "/health"
	p.waitFor(t, fmt.Sprintf("status %d of %s", want, url), func() bool {
		status, _ := get(url)
		return status == want
	})
}

// waitForMetric waits until /metrics has the line.
func (p *process) waitForMetric(t *testing.T, line string) {
	t.Helper()
	url := "http://" + p.monitorAddr(t) + "/metrics"
	p.waitFor(t, line, func() bool {
		_, body := get(url)
		return strings.Contains(body, "\n"+line+"\n")
	})
}

// get returns status 0 while the server does not answer.
func get(url string) (status int, body string) {
	client := http.Client{Timeout: time.Second}
	resp, err := client.Get(url)
	if err != nil {
		return 0, ""
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, ""
	}
	return resp.StatusCode, string(raw)
}

// waitForExit waits until the program has ended.
func (p *process) waitForExit(t *testing.T, limit time.Duration) {
	t.Helper()
	select {
	case <-p.exited:
	case <-time.After(limit):
		require.FailNow(t, p.name+" is still running", "limit %s", limit)
	}
}

// stop sends sig and expects the program to end with status 0 in time.
func (p *process) stop(t *testing.T, sig os.Signal) {
	t.Helper()
	require.NoError(t, p.cmd.Process.Signal(sig))
	p.waitForExit(t, stopLimit)
	require.Zero(t, p.cmd.ProcessState.ExitCode(), "exit status of %s", p.name)
}
