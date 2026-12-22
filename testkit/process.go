package testkit

import (
	"bufio"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"
)

const childEnv = "TRELLIS_TEST_CHILD"

// IsTestProcess reports whether this test binary was started by
// StartTestProcess: the child test runs only then.
func IsTestProcess() bool { return os.Getenv(childEnv) == "1" }

// Process is a copy of the test binary running one test: something to kill
// with SIGKILL, as a crashed replica dies (BASE §11.7a), which no in-process
// stop can imitate.
type Process struct {
	cmd   *exec.Cmd
	lines chan string
}

// StartTestProcess runs the test named test (it must call IsTestProcess and
// skip otherwise) in a child process with env added ("KEY=value"). The
// child reports progress by printing lines.
func StartTestProcess(t testing.TB, test string, env ...string) *Process {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^"+test+"$", "-test.v", "-test.count=1")
	cmd.Env = append(append(os.Environ(), childEnv+"=1"), env...)
	cmd.Stderr = os.Stderr
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	p := &Process{cmd: cmd, lines: make(chan string, 100)}
	go func() {
		sc := bufio.NewScanner(out)
		for sc.Scan() {
			p.lines <- sc.Text()
		}
		close(p.lines)
	}()
	t.Cleanup(p.Kill)
	return p
}

// WaitFor waits until the child prints a line containing s.
func (p *Process) WaitFor(t testing.TB, s string, timeout time.Duration) {
	t.Helper()
	p.WaitForLine(t, s, timeout)
}

// WaitForLine waits until the child prints a line containing s, and
// returns that line.
func (p *Process) WaitForLine(t testing.TB, s string, timeout time.Duration) string {
	t.Helper()
	deadline := time.After(timeout)
	for {
		select {
		case l, ok := <-p.lines:
			if !ok {
				t.Fatalf("the child exited before printing %q", s)
				return ""
			}
			if strings.Contains(l, s) {
				return l
			}
		case <-deadline:
			t.Fatalf("the child did not print %q within %s", s, timeout)
			return ""
		}
	}
}

// Terminate sends SIGTERM, as Kubernetes does on a rollout, and waits for
// the child to exit; it returns the child's exit error (nil for 0).
func (p *Process) Terminate(t testing.TB, timeout time.Duration) error {
	t.Helper()
	if err := p.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	exited := make(chan error, 1)
	go func() { exited <- p.cmd.Wait() }()
	select {
	case err := <-exited:
		return err
	case <-time.After(timeout):
		t.Fatalf("the child did not exit within %s of SIGTERM", timeout)
		return nil
	}
}

// Kill ends the child with SIGKILL: no deferred function, no shutdown hook,
// no clean close of its connections runs.
func (p *Process) Kill() {
	if p.cmd.Process != nil && p.cmd.ProcessState == nil {
		_ = p.cmd.Process.Kill()
		_ = p.cmd.Wait()
	}
}
