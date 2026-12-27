//go:build linux

package rabbitmq

import (
	"context"
	"fmt"
	"net"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fullAcceptQueue returns a local port whose accept queue is full. A TCP
// connect to it does not complete.
func fullAcceptQueue(t *testing.T) int {
	t.Helper()
	fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM, 0)
	require.NoError(t, err)
	t.Cleanup(func() { _ = syscall.Close(fd) })
	require.NoError(t, syscall.Bind(fd, &syscall.SockaddrInet4{Addr: [4]byte{127, 0, 0, 1}}))
	// A backlog of 0 leaves room for one connection in the accept queue.
	require.NoError(t, syscall.Listen(fd, 0))
	sa, err := syscall.Getsockname(fd)
	require.NoError(t, err)
	port := sa.(*syscall.SockaddrInet4).Port
	for range 3 {
		if conn, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", port), 300*time.Millisecond); err == nil {
			t.Cleanup(func() { _ = conn.Close() })
		}
	}
	return port
}

// Only the context ends the TCP connect.
func TestCancelUnblocksTheTCPConnect(t *testing.T) {
	t.Parallel()
	port := fullAcceptQueue(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := Dial(ctx, Config{Host: "127.0.0.1", Port: port, User: "lab", Password: "lab", VHost: "/lab"})
		done <- err
	}()
	time.AfterFunc(500*time.Millisecond, cancel)
	started := time.Now()

	select {
	case err := <-done:
		took := time.Since(started) - 500*time.Millisecond
		assert.ErrorIs(t, err, context.Canceled)
		assert.Less(t, took, time.Second, "time from cancel to return")
	case <-time.After(6 * time.Second):
		t.Fatal("Dial is still blocked 5.5 s after the cancel")
	}
}

func TestDialWithinBoundsTheTCPConnect(t *testing.T) {
	t.Parallel()
	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(fullAcceptQueue(t)))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err := dialWithin(ctx, "tcp", addr, 100*time.Millisecond)

	var failure net.Error
	require.ErrorAs(t, err, &failure)
	assert.True(t, failure.Timeout())
	assert.NoError(t, ctx.Err(), "the connect waited for its context")
}
