package monitor

import (
	"errors"
	"io"
	"log"
	"net/http"
	"os"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMain(m *testing.M) {
	log.SetOutput(io.Discard)
	os.Exit(m.Run())
}

func get(t *testing.T, s *Server, path string) (int, string) {
	t.Helper()
	resp, err := http.Get("http://" + s.Addr() + path)
	require.NoError(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp.StatusCode, string(body)
}

func start(t *testing.T, read func(Emit), checks Checks, families ...Family) *Server {
	t.Helper()
	s, err := Start("127.0.0.1:0", checks, Snapshot(families, read))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, s.Close()) })
	return s
}

func TestMetricsReadTheCountsAtEveryScrape(t *testing.T) {
	packets := Counter("feed_packets_total", "Packets by group.", "group")
	queue := Gauge("feed_queue", "Waiting packets.")
	var n atomic.Uint64
	s := start(t, func(emit Emit) {
		emit(packets, float64(n.Add(1)), "price")
		emit(queue, 7)
	}, nil, packets, queue)

	_, first := get(t, s, "/metrics")
	code, second := get(t, s, "/metrics")

	assert.Equal(t, http.StatusOK, code)
	assert.Contains(t, first, "feed_packets_total{group=\"price\"} 1\n")
	assert.Contains(t, second, "feed_packets_total{group=\"price\"} 2\n")
	assert.Contains(t, second, "# TYPE feed_packets_total counter\n")
	assert.Contains(t, second, "# TYPE feed_queue gauge\nfeed_queue 7\n")
	assert.Contains(t, second, "go_goroutines ")
}

func TestHealthNamesThePartThatFailed(t *testing.T) {
	var lost atomic.Bool
	s := start(t, func(Emit) {}, Checks{
		"input": func() error { return nil },
		"output": func() error {
			if lost.Load() {
				return errors.New("no connection to the broker")
			}
			return nil
		},
	})

	code, body := get(t, s, "/health")
	assert.Equal(t, http.StatusOK, code)
	assert.JSONEq(t, `{"status":"ok"}`, body)

	lost.Store(true)
	code, body = get(t, s, "/health")
	assert.Equal(t, http.StatusServiceUnavailable, code)
	assert.JSONEq(t, `{"status":"unavailable","problems":{"output":"no connection to the broker"}}`, body)

	lost.Store(false)
	code, _ = get(t, s, "/health")
	assert.Equal(t, http.StatusOK, code)
}

func TestStartReportsAnAddressThatIsTaken(t *testing.T) {
	first := start(t, func(Emit) {}, nil)

	_, err := Start(first.Addr(), nil)

	assert.ErrorContains(t, err, "monitor: listen tcp")
}
