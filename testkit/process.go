package testkit

import (
	"bufio"
	"os"
	"os/exec"
	"strings"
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
	deadline := time.After(timeout)
	for {
		select {
		case l, ok := <-p.lines:
			if !ok {
				t.Fatalf("the child exited before printing %q", s)
			}
			if strings.Contains(l, s) {
				return
			}
		case <-deadline:
			t.Fatalf("the child did not print %q within %s", s, timeout)
		}
	}
}

// Kill ends the child with SIGKILL: no deferred function, no shutdown hook,
// no clean close of its connections runs.
func (p *Process) Kill() {
	if p.cmd.Process != nil {
		_ = p.cmd.Process.Kill()
		_ = p.cmd.Wait()
	}
}
