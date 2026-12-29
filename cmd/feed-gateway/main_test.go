package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/chaugiakhang193/go-mini-feed/internal/broker"
	"github.com/chaugiakhang193/go-mini-feed/internal/config"
	"github.com/chaugiakhang193/go-mini-feed/internal/gateway"
	"github.com/chaugiakhang193/go-mini-feed/internal/logger"
	"github.com/chaugiakhang193/go-mini-feed/internal/multicast"
)

func TestPrintConfigNeverPrintsThePassword(t *testing.T) {
	app, err := config.LoadApp("../../configs/config.yaml")
	require.NoError(t, err)
	mc, err := config.LoadMulticast("../../configs/multicast/demo.yaml")
	require.NoError(t, err)
	env := &config.Env{
		RabbitMQHost:     "localhost",
		RabbitMQPort:     5672,
		RabbitMQUser:     "lab",
		RabbitMQPassword: "s3cr3t-value",
		RedisAddr:        "localhost:6379",
	}

	var out bytes.Buffer
	printConfig(&out, app, mc, env)

	assert.NotContains(t, out.String(), "s3cr3t-value")
	assert.Contains(t, out.String(), "lab@localhost:5672 vhost=/lab password=******")
	assert.Contains(t, out.String(), "security_definition  239.255.10.1:46001 raw_log=true")
	assert.Contains(t, out.String(), "replica     vhost=/lab-replica queue=10000\n")
}

func TestMask(t *testing.T) {
	assert.Equal(t, "(empty)", mask(""))
	assert.Equal(t, "******", mask("x"))
	assert.Equal(t, "******", mask("a much longer secret"))
}

func TestDialReplicasReturnsAnErrorWithoutLogKeys(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := ln.Addr().(*net.TCPAddr).Port
	require.NoError(t, ln.Close())
	env := &config.Env{RabbitMQHost: "127.0.0.1", RabbitMQPort: port, RabbitMQUser: "lab", RabbitMQPassword: "lab"}

	_, err = dialReplicas(context.Background(), env, []config.Replica{{VHost: "/lab-replica"}})

	require.Error(t, err)
	assert.True(t, strings.HasPrefix(err.Error(), "replica: dial 127.0.0.1:"), err.Error())
	assert.Equal(t, 1, strings.Count(err.Error(), "/lab-replica"), err.Error())
	assert.NotContains(t, err.Error(), "op=")
}

func TestCloseBrokerReportsReturnsCollectedDuringClose(t *testing.T) {
	for _, tc := range []struct {
		name     string
		closeErr error
	}{
		{name: "success"},
		{name: "close error", closeErr: errors.New("close was not confirmed")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var logged bytes.Buffer
			output := log.Writer()
			log.SetOutput(&logged)
			t.Cleanup(func() { log.SetOutput(output) })

			var collected uint64
			closeBroker(func() error {
				collected = 1
				return tc.closeErr
			}, func() uint64 { return collected })

			assert.Contains(t, logged.String(), "op=unroutable_total count=1")
			if tc.closeErr != nil {
				assert.Contains(t, logged.String(), "op=broker_close_failed err=close was not confirmed")
			}
		})
	}
}

func TestRoutesFollowTheGroupFile(t *testing.T) {
	mc, err := config.LoadMulticast("../../configs/multicast/demo.yaml")
	require.NoError(t, err)

	got := routes(mc)

	want := gateway.Route{Exchange: "demo_all_raw", RoutingKey: "all"}
	assert.Equal(t, map[string]gateway.Route{
		"security_definition": want,
		"price":               want,
		"snapshot":            want,
		"heartbeat":           want,
	}, got)
}

// recordingBroker keeps what the gateway publishes. It stands in for the
// broker so that these tests need no RabbitMQ. When want is above zero,
// received is closed once want envelopes have arrived.
type recordingBroker struct {
	mu        sync.Mutex
	declared  []string
	published []broker.Envelope
	want      int
	received  chan struct{}
}

func (r *recordingBroker) DeclareExchange(_ context.Context, name string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.declared = append(r.declared, name)
	return nil
}

func (r *recordingBroker) Publish(_ context.Context, e broker.Envelope) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.published = append(r.published, e)
	if r.want > 0 && len(r.published) == r.want {
		close(r.received)
	}
	return nil
}

func (r *recordingBroker) Sync(context.Context) error { return nil }

func (r *recordingBroker) Close() error { return nil }

// loopbackListener opens a unicast socket on 127.0.0.1 for group and returns
// its listener and a client connected to it.
func loopbackListener(t *testing.T, group string, rec multicast.Recorder) (*multicast.Listener, *net.UDPConn) {
	t.Helper()
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	client, err := net.DialUDP("udp4", nil, conn.LocalAddr().(*net.UDPAddr))
	require.NoError(t, err)
	t.Cleanup(func() { client.Close() })
	return multicast.NewListener(group, conn, testDeadline, rec), client
}

const testDeadline = 500 * time.Millisecond

func TestGatewayPublishesEachGroupAndStopsOnCancel(t *testing.T) {
	dir := t.TempDir()
	raw := logger.NewRaw(dir, "demo", 16)
	on, off := true, false
	a, clientA := loopbackListener(t, "a", recorderFor(config.Group{RawLog: &on}, raw))
	b, clientB := loopbackListener(t, "b", recorderFor(config.Group{RawLog: &off}, raw))
	c, _ := loopbackListener(t, "c", nil)
	rb := &recordingBroker{want: 3, received: make(chan struct{})}
	cfg := gateway.Config{
		QueueSize:    16,
		DrainTimeout: time.Second,
		Routes: map[string]gateway.Route{
			"a": {Exchange: "ex", RoutingKey: "ka"},
			"b": {Exchange: "ex", RoutingKey: "kb"},
			"c": {Exchange: "ex", RoutingKey: "kc"},
		},
	}
	ctx, cancel := context.WithCancel(context.Background())
	type result struct {
		stats gateway.Stats
		err   error
	}
	done := make(chan result, 1)
	go func() {
		stats, err := gateway.Run(ctx, rb, cfg, []gateway.Source{a, b, c})
		done <- result{stats, err}
	}()

	for _, msg := range []string{"a1", "a2"} {
		_, err := clientA.Write([]byte(msg))
		require.NoError(t, err)
	}
	_, err := clientB.Write([]byte("b1"))
	require.NoError(t, err)
	// The cancel waits until the broker holds all three packets. A busy
	// machine can delay the readers.
	select {
	case <-rb.received:
	case <-time.After(5 * time.Second):
		cancel()
		require.FailNow(t, "the broker did not receive the three packets")
	}
	cancel()
	cancelled := time.Now()

	var res result
	select {
	case res = <-done:
	case <-time.After(2 * time.Second):
		require.FailNow(t, "Run did not return after cancel")
	}
	assert.LessOrEqual(t, time.Since(cancelled), 2*time.Second)
	require.NoError(t, res.err)
	require.NoError(t, raw.Close())
	assert.Equal(t, map[string]uint64{"a": 2, "b": 1, "c": 0}, res.stats.Packets)
	assert.Equal(t, uint64(3), res.stats.Published)
	assert.Equal(t, []string{"ex"}, rb.declared)
	// The listeners run on their own goroutines. Only the order within a
	// group is fixed.
	bodies := map[string][]string{}
	for _, e := range rb.published {
		assert.Equal(t, "ex", e.Exchange)
		bodies[e.RoutingKey] = append(bodies[e.RoutingKey], string(e.Body))
	}
	assert.Equal(t, map[string][]string{"ka": {"a1", "a2"}, "kb": {"b1"}}, bodies)

	// The day directory is matched with a wildcard so the test does not
	// depend on the date at which the packets were received. Two packets that
	// arrive on both sides of midnight UTC land in two files. The lines are
	// summed over every match.
	rawA, err := filepath.Glob(filepath.Join(dir, "*", "demo", "a.raw"))
	require.NoError(t, err)
	require.NotEmpty(t, rawA)
	var lineCount int
	for _, path := range rawA {
		lines, err := os.ReadFile(path)
		require.NoError(t, err)
		lineCount += bytes.Count(lines, []byte("\n"))
	}
	assert.Equal(t, 2, lineCount)
	rawB, err := filepath.Glob(filepath.Join(dir, "*", "demo", "b.raw"))
	require.NoError(t, err)
	assert.Empty(t, rawB)
}

// brokenConn fails every read with a socket error.
type brokenConn struct{}

func (brokenConn) Read([]byte) (int, error)        { return 0, errors.New("boom") }
func (brokenConn) SetReadDeadline(time.Time) error { return nil }

func TestGatewayStopsEveryListenerWhenOneFails(t *testing.T) {
	healthy, _ := loopbackListener(t, "a", nil)
	broken := multicast.NewListener("b", brokenConn{}, testDeadline, nil)
	cfg := gateway.Config{
		QueueSize:    16,
		DrainTimeout: time.Second,
		Routes: map[string]gateway.Route{
			"a": {Exchange: "ex", RoutingKey: "ka"},
			"b": {Exchange: "ex", RoutingKey: "kb"},
		},
	}
	done := make(chan error, 1)
	go func() {
		_, err := gateway.Run(context.Background(), &recordingBroker{}, cfg, []gateway.Source{healthy, broken})
		done <- err
	}()

	select {
	case err := <-done:
		require.Error(t, err)
		assert.Contains(t, err.Error(), "group b")
		assert.Contains(t, err.Error(), "boom")
	case <-time.After(2 * time.Second):
		require.FailNow(t, "Run kept going after a listener failed")
	}
}

func TestRecorderForSkipsGroupsWithoutRawLog(t *testing.T) {
	raw := logger.NewRaw(t.TempDir(), "demo", 1)
	t.Cleanup(func() { raw.Close() })
	on, off := true, false

	assert.Same(t, raw, recorderFor(config.Group{RawLog: &on}, raw))
	// testify's Nil also accepts a nil *logger.Raw stored in the interface.
	// The listener compares the interface with nil. Only == nil proves that
	// it will not call Record.
	rec := recorderFor(config.Group{RawLog: &off}, raw)
	assert.True(t, rec == nil, "recorderFor returned %T, not a nil interface", rec)
}

// freePort returns a UDP port that was free a moment ago.
func freePort(t *testing.T) int {
	t.Helper()
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{})
	require.NoError(t, err)
	port := conn.LocalAddr().(*net.UDPAddr).Port
	require.NoError(t, conn.Close())
	return port
}

func TestJoinClosesTheOpenSocketsWhenOneGroupFails(t *testing.T) {
	off := false
	port := freePort(t)
	mc := &config.Multicast{Market: "demo", Groups: []config.Group{
		{Name: "first", Address: "239.255.10.240", Port: port, RawLog: &off},
		{Name: "second", Address: "239.255.10", Port: port, RawLog: &off},
	}}

	_, _, err := join(mc, nil, config.Gateway{ReadBufferBytes: 65536, ReadDeadline: testDeadline}, nil)

	require.ErrorContains(t, err, "group second")
	// A plain socket cannot share the port with one that is still open.
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{Port: port})
	require.NoError(t, err, "the socket of the first group is still open")
	require.NoError(t, conn.Close())
}

func TestJoinWarnsAboutAShortReadBuffer(t *testing.T) {
	raw, err := os.ReadFile("/proc/sys/net/core/rmem_max")
	if err != nil {
		t.Skipf("the granted size is read back only on Linux: %v", err)
	}
	limit, err := strconv.Atoi(strings.TrimSpace(string(raw)))
	require.NoError(t, err)
	off := false
	mc := &config.Multicast{Market: "demo", Groups: []config.Group{
		{Name: "price", Address: "239.255.10.241", Port: freePort(t), RawLog: &off},
	}}

	for _, tt := range []struct {
		name string
		size int
		want string
	}{
		{"within the limit", 65536, " op=read_buffer group=price requested=65536 granted=65536\n"},
		{"above the limit", 2 * limit, fmt.Sprintf(" WARN op=read_buffer group=price requested=%d granted=%d hint=raise net.core.rmem_max\n", 2*limit, limit)},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var logged bytes.Buffer
			output := log.Writer()
			log.SetOutput(&logged)
			t.Cleanup(func() { log.SetOutput(output) })

			sources, conns, err := join(mc, nil, config.Gateway{ReadBufferBytes: tt.size, ReadDeadline: testDeadline}, nil)

			require.NoError(t, err)
			t.Cleanup(func() { closeAll(conns) })
			require.Len(t, sources, 1)
			assert.Equal(t, "price", sources[0].Group())
			assert.True(t, strings.HasSuffix(logged.String(), tt.want), logged.String())
		})
	}
}
