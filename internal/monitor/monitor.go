// Package monitor serves the metrics and the health of a process over HTTP, on
// a port apart from the feed. GET /metrics answers in the Prometheus text
// format, GET /health with one line of JSON.
package monitor

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Checks holds one check per part of the process, by name. A check returns an
// error while its part cannot do its work. The checks run on the goroutines of
// the HTTP requests, and they answer from memory without a wait.
type Checks map[string]func() error

// Server answers the requests until Close.
type Server struct {
	http *http.Server
	addr net.Addr
	done chan struct{}
}

// Start listens on addr and serves the result of checks, the metrics and those
// of the Go runtime. An address that is taken is an error. A scrape would
// otherwise read the counts of another process.
func Start(addr string, checks Checks, metrics ...prometheus.Collector) (*Server, error) {
	registry := prometheus.NewRegistry()
	metrics = append([]prometheus.Collector{
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	}, metrics...)
	for _, c := range metrics {
		if err := registry.Register(c); err != nil {
			return nil, fmt.Errorf("register metrics: %w", err)
		}
	}
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(registry, promhttp.HandlerOpts{}))
	mux.HandleFunc("GET /health", checks.serve)

	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("monitor: %w", err)
	}
	s := &Server{
		http: &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second},
		addr: listener.Addr(),
		done: make(chan struct{}),
	}
	go func() {
		defer close(s.done)
		if err := s.http.Serve(listener); !errors.Is(err, http.ErrServerClosed) {
			log.Printf("WARN op=monitor_failed err=%v", err)
		}
	}()
	log.Printf("op=monitor_started addr=%s", s.addr)
	return s, nil
}

// Addr returns the address the server listens on.
func (s *Server) Addr() string { return s.addr.String() }

// Close stops the server. A request that is being answered is cut off.
func (s *Server) Close() error {
	err := s.http.Close()
	<-s.done
	return err
}

// report is the body of /health.
type report struct {
	Status string `json:"status"`
	// Problems holds the error of every check that failed.
	Problems map[string]string `json:"problems,omitempty"`
}

// serve answers 200 when every check passes and 503 otherwise. The status
// code is enough for a supervisor, and the body names the part that failed.
func (c Checks) serve(w http.ResponseWriter, _ *http.Request) {
	r := report{Status: "ok"}
	code := http.StatusOK
	for name, check := range c {
		if err := check(); err != nil {
			if r.Problems == nil {
				r.Problems = make(map[string]string)
			}
			r.Problems[name] = err.Error()
			r.Status, code = "unavailable", http.StatusServiceUnavailable
		}
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	// The client is gone when this fails, and nobody waits for the answer.
	_ = json.NewEncoder(w).Encode(r)
}
