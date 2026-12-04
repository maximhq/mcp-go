//go:build unix

package transport

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestStdio_ProcessReaped_FalseBeforeStart(t *testing.T) {
	s := NewStdio("/bin/sh", nil, "-c", "cat >/dev/null")
	require.False(t, s.ProcessReaped(), "no process was started")
	require.NoError(t, s.Close(), "closing an unstarted transport is a no-op")
	require.False(t, s.ProcessReaped(), "Close without a process is not reap evidence")
	require.ErrorIs(t, s.Start(context.Background()), ErrTransportClosed)
	require.False(t, s.ProcessReaped())

	s = NewStdio("/bin/sh", nil, "-c", "cat >/dev/null")
	require.False(t, s.ProcessReaped())
	require.NoError(t, s.Start(context.Background()))
	require.False(t, s.ProcessReaped(), "running child reported reaped")
	require.NoError(t, s.Close())
	require.True(t, s.ProcessReaped())
}

func TestStdio_ProcessReaped_TrueAfterNonzeroExit(t *testing.T) {
	s := NewStdio("/bin/sh", nil, "-c", "cat >/dev/null; exit 3")
	require.NoError(t, s.Start(context.Background()))
	err := s.Close()
	var exitErr *exec.ExitError
	require.ErrorAs(t, err, &exitErr, "the nonzero exit stays visible from Close")
	require.Equal(t, 3, exitErr.ExitCode())
	require.True(t, s.ProcessReaped(), "a nonzero exit still has a ProcessState")
}

// gatedWriter blocks the first stderr Write until released. exec.Cmd.Wait
// does not return until its stderr copy goroutine finishes, so this holds
// Wait open after the child itself has exited, deterministically and without
// an unkillable process.
type gatedWriter struct {
	entered, release chan struct{}
	once             sync.Once
}

func (w *gatedWriter) Write(p []byte) (int, error) {
	w.once.Do(func() { close(w.entered) })
	<-w.release
	return len(p), nil
}

func TestStdio_ProcessReaped_AfterDelayedWaitFollowingCloseTimeout(t *testing.T) {
	w := &gatedWriter{entered: make(chan struct{}), release: make(chan struct{})}
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(w.release) }) }
	t.Cleanup(release)
	s := NewStdioWithOptions("/bin/sh", nil, []string{"-c", "echo held >&2; exec sleep 30"},
		WithCommandFunc(func(ctx context.Context, command string, env []string, args []string) (*exec.Cmd, error) {
			cmd := exec.CommandContext(ctx, command, args...)
			cmd.Env = append(os.Environ(), env...)
			cmd.Cancel = nil
			cmd.Stderr = w
			return cmd, nil
		}))
	require.NoError(t, s.Start(context.Background()))
	select {
	case <-w.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("child did not write to stderr")
	}

	// Bounded by the fixed SDK sequence: 2s EOF + 3s TERM + 3s after KILL.
	start := time.Now()
	err := s.Close()
	elapsed := time.Since(start)
	require.True(t, errors.Is(err, ErrChildShutdownTimeout), "Close must time out while Wait is held: %v", err)
	require.Less(t, elapsed, gracefulShutdownTimeout+2*forceKillTimeout+2*time.Second)
	require.False(t, s.ProcessReaped(), "Wait has not returned")

	release()
	require.Eventually(t, s.ProcessReaped, 5*time.Second, 10*time.Millisecond,
		"Wait returning later must confirm the reap asynchronously")
	require.NoError(t, s.Close(), "a repeated Close returns nil; ProcessReaped is the evidence")
}
