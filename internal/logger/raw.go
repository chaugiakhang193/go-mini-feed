// Package logger keeps the raw feed on disk: every packet a listener records
// is appended to a per-day, per-group file by one background writer.
package logger

import (
	"bufio"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/chaugiakhang193/go-mini-feed/internal/multicast"
)

// flushInterval bounds how much of the raw feed a crash can lose. Flushing
// per packet would cost one write syscall per datagram.
const flushInterval = time.Second

var _ multicast.Recorder = (*Raw)(nil)

// ErrWrite is returned by Close when an operation on at least one raw file
// failed. The operation is opening, writing, flushing or closing. The error
// gives the number of failed files. It does not say how many packets were lost.
// Each failing file is logged once as op=raw_log_write_failed with the cause.
var ErrWrite = errors.New("raw log write failed")

// Raw writes packets to <dir>/<YYYY-MM-DD>/<market>/<group>.raw, one line per
// packet:
//
//	<received at, RFC 3339 UTC> <payload length> <payload bytes>
//
// The payload is written unchanged, SOH and line breaks included. The length
// lets a reader split lines whose payload contains LF.
type Raw struct {
	dir     string
	market  string
	queue   chan multicast.Packet
	done    chan struct{}
	dropped atomic.Uint64

	// The fields below belong to the writer goroutine.
	day      string
	files    map[string]*rawFile
	failed   map[string]bool
	reported uint64
	line     []byte
}

type rawFile struct {
	f *os.File
	w *bufio.Writer
}

// NewRaw starts the writer goroutine. queueSize is the number of packets that
// can wait for the disk before Record starts dropping.
func NewRaw(dir, market string, queueSize int) *Raw {
	return newRaw(dir, market, queueSize, nil)
}

// newRaw is NewRaw with a gate the writer waits on before it takes the first
// packet. Tests close the gate to release a writer they hold back.
func newRaw(dir, market string, queueSize int, gate <-chan struct{}) *Raw {
	r := &Raw{
		dir:    dir,
		market: market,
		queue:  make(chan multicast.Packet, queueSize),
		done:   make(chan struct{}),
		files:  make(map[string]*rawFile),
		failed: make(map[string]bool),
	}
	go r.run(gate)
	return r
}

// Record queues p for the writer without blocking. A full queue drops the
// packet and counts it. A slow disk never stalls the socket reader.
func (r *Raw) Record(p multicast.Packet) bool {
	select {
	case r.queue <- p:
		return true
	default:
		r.dropped.Add(1)
		return false
	}
}

// Dropped returns the number of packets Record has dropped.
func (r *Raw) Dropped() uint64 {
	return r.dropped.Load()
}

// Close writes every queued packet, flushes and closes the files. It returns
// ErrWrite when an operation on any file failed, and nil otherwise. The cause
// of each failure was logged when it happened. Close must be called once, after
// every goroutine that calls Record has returned.
func (r *Raw) Close() error {
	close(r.queue)
	<-r.done
	// The writer has exited and closing done orders its last write to failed
	// before this read.
	if len(r.failed) > 0 {
		return fmt.Errorf("%w: %d file(s)", ErrWrite, len(r.failed))
	}
	return nil
}

func (r *Raw) run(gate <-chan struct{}) {
	defer close(r.done)
	if gate != nil {
		<-gate
	}
	ticker := time.NewTicker(flushInterval)
	defer ticker.Stop()
	for {
		select {
		case p, ok := <-r.queue:
			if !ok {
				r.closeFiles()
				r.reportDropped()
				return
			}
			r.write(p)
		case <-ticker.C:
			for path, rf := range r.files {
				if err := rf.w.Flush(); err != nil {
					r.fail(path, err)
				}
			}
			r.reportDropped()
		}
	}
}

func (r *Raw) write(p multicast.Packet) {
	at := p.ReceivedAt.UTC()
	// The date comes from the receive time. A packet received just before
	// midnight lands in that day's file even when it is written after.
	day := at.Format(time.DateOnly)
	if day != r.day {
		r.closeFiles()
		r.day = day
	}
	path := filepath.Join(r.dir, day, r.market, p.Group+".raw")
	rf, err := r.open(path)
	if err != nil {
		r.fail(path, err)
		return
	}

	r.line = at.AppendFormat(r.line[:0], time.RFC3339Nano)
	r.line = append(r.line, ' ')
	r.line = strconv.AppendInt(r.line, int64(len(p.Data)), 10)
	r.line = append(r.line, ' ')
	r.line = append(r.line, p.Data...)
	r.line = append(r.line, '\n')
	if _, err := rf.w.Write(r.line); err != nil {
		r.fail(path, err)
	}
}

func (r *Raw) open(path string) (*rawFile, error) {
	if rf, ok := r.files[path]; ok {
		return rf, nil
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, err
	}
	rf := &rawFile{f: f, w: bufio.NewWriter(f)}
	r.files[path] = rf
	return rf, nil
}

// closeFiles flushes and closes every open file. A failure is logged once per
// file by fail.
func (r *Raw) closeFiles() {
	for path, rf := range r.files {
		if err := errors.Join(rf.w.Flush(), rf.f.Close()); err != nil {
			r.fail(path, err)
		}
		delete(r.files, path)
	}
}

// fail logs the first error of each file. A full disk fails every later write
// to the same file, and one line per packet would flood the log.
func (r *Raw) fail(path string, err error) {
	if r.failed[path] {
		return
	}
	r.failed[path] = true
	log.Printf("op=raw_log_write_failed file=%s err=%v", path, err)
}

// reportDropped logs the drops since the last report, at most once per flush
// interval.
func (r *Raw) reportDropped() {
	total := r.dropped.Load()
	if total == r.reported {
		return
	}
	log.Printf("op=raw_log_dropped count=%d total=%d", total-r.reported, total)
	r.reported = total
}
