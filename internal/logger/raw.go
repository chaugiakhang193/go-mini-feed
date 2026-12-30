// Package logger keeps the raw feed on disk: every packet a listener records
// is appended to a per-day, per-group file by one background writer.
package logger

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/chaugiakhang193/go-mini-feed/internal/multicast"
)

const (
	// flushInterval bounds how much of the raw feed a crash can lose. Flushing
	// per packet would cost one write syscall per datagram.
	flushInterval = time.Second

	// bufferSize is the number of waiting bytes that are written without
	// waiting for the flush interval.
	bufferSize = 4096

	// retryInterval is the time a file that failed is left alone. A full disk
	// refuses every write, and trying each packet would cost several system
	// calls per datagram.
	retryInterval = 5 * time.Second
)

var _ multicast.Recorder = (*Raw)(nil)

// ErrWrite is returned by Close when an operation on at least one raw file
// failed, even if the file could be written again later. The operation is
// opening, writing or closing. The error gives the number of these files and
// of the packets missing in them.
var ErrWrite = errors.New("raw log write failed")

// Raw writes packets to <dir>/<YYYY-MM-DD>/<market>/<group>.raw, one line per
// packet:
//
//	<received at, RFC 3339 UTC> <payload length> <payload bytes>
//
// The payload is written unchanged, SOH and line breaks included. The length
// lets a reader split lines whose payload contains LF.
//
// A file that cannot be written, on a full disk for example, is closed and
// opened again after retryInterval. The packets of its group are lost and
// counted meanwhile. A write that stops in the middle of a line is cut off the
// file. The length of an unfinished line would make a reader take the next
// line for the rest of the payload.
type Raw struct {
	dir      string
	market   string
	queue    chan multicast.Packet
	done     chan struct{}
	dropped  atomic.Uint64
	lost     atomic.Uint64
	openFile func(path string) (file, error)

	// The fields below belong to the writer goroutine.
	day      string
	files    map[string]*rawFile
	outages  map[string]*outage
	failed   map[string]bool
	reported uint64
}

// file is the part of *os.File the writer uses. Tests replace it.
type file interface {
	io.WriteCloser
	Stat() (fs.FileInfo, error)
}

// rawFile is an open file and the lines that wait to be written to it. Every
// write holds whole lines.
type rawFile struct {
	f       file
	buf     []byte
	packets uint64 // number of lines in buf
}

// outage is the state of a file from its first failure until a write works.
type outage struct {
	retryAt time.Time
	lost    uint64
	// torn is the number of bytes to cut off the end of the file. failed is the
	// file they are in, as the failed write left it.
	torn   int64
	failed fs.FileInfo
}

// NewRaw starts the writer goroutine. queueSize is the number of packets that
// can wait for the disk before Record starts dropping.
func NewRaw(dir, market string, queueSize int) *Raw {
	r := newRaw(dir, market, queueSize)
	go r.run(nil)
	return r
}

// newRaw returns a Raw whose writer has not started. Tests replace openFile
// first.
func newRaw(dir, market string, queueSize int) *Raw {
	return &Raw{
		dir:      dir,
		market:   market,
		queue:    make(chan multicast.Packet, queueSize),
		done:     make(chan struct{}),
		openFile: openAppend,
		files:    make(map[string]*rawFile),
		outages:  make(map[string]*outage),
		failed:   make(map[string]bool),
	}
}

func openAppend(path string) (file, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	// Returning the *os.File directly would turn a nil file into a non-nil
	// interface.
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, err
	}
	return f, nil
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

// Lost returns the number of packets Record has queued and the writer could
// not write to their file.
func (r *Raw) Lost() uint64 {
	return r.lost.Load()
}

// Close writes every queued packet and closes the files. It returns ErrWrite
// when an operation on any file failed, and nil otherwise. The cause of each
// failure was logged when it happened. Close must be called once, after every
// goroutine that calls Record has returned.
func (r *Raw) Close() error {
	close(r.queue)
	<-r.done
	// The writer has exited and closing done orders its last write to failed
	// before this read.
	if len(r.failed) > 0 {
		return fmt.Errorf("%w: %d file(s), %d packet(s) lost", ErrWrite, len(r.failed), r.Lost())
	}
	return nil
}

// run is the writer goroutine. It takes the first packet once gate is closed,
// or at once when gate is nil.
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
				r.flush(path, rf)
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
	rf, ok := r.files[path]
	if !ok {
		if o := r.outages[path]; o != nil && time.Now().Before(o.retryAt) {
			r.lose(o, 1)
			return
		}
		var err error
		if rf, err = r.open(path); err != nil {
			r.fail(path, 1, 0, nil, err)
			return
		}
	}

	rf.buf = at.AppendFormat(rf.buf, time.RFC3339Nano)
	rf.buf = append(rf.buf, ' ')
	rf.buf = strconv.AppendInt(rf.buf, int64(len(p.Data)), 10)
	rf.buf = append(rf.buf, ' ')
	rf.buf = append(rf.buf, p.Data...)
	rf.buf = append(rf.buf, '\n')
	rf.packets++
	if len(rf.buf) >= bufferSize {
		r.flush(path, rf)
	}
}

func (r *Raw) open(path string) (*rawFile, error) {
	if o := r.outages[path]; o != nil {
		if err := o.cut(path); err != nil {
			return nil, err
		}
	}
	f, err := r.openFile(path)
	if err != nil {
		return nil, err
	}
	rf := &rawFile{f: f}
	r.files[path] = rf
	return rf, nil
}

// flush writes the waiting lines of rf. A failure closes the file and gives
// the lines up. The end of an outage shows here and not in open. A full disk
// still opens files.
func (r *Raw) flush(path string, rf *rawFile) {
	if len(rf.buf) == 0 {
		return
	}
	n, err := rf.f.Write(rf.buf)
	if err != nil {
		var failed fs.FileInfo
		if n > 0 {
			failed, _ = rf.f.Stat()
		}
		// A file deleted to make room keeps its space until it is closed.
		rf.f.Close()
		delete(r.files, path)
		r.fail(path, rf.packets, int64(n), failed, err)
		return
	}
	rf.buf, rf.packets = rf.buf[:0], 0
	if o := r.outages[path]; o != nil {
		log.Printf("op=raw_log_resumed file=%s lost=%d", path, o.lost)
		delete(r.outages, path)
	}
}

// closeFiles writes the waiting lines and closes every file. The outages end
// with it, since no packet comes for these files any more.
func (r *Raw) closeFiles() {
	for path, rf := range r.files {
		r.flush(path, rf)
		if _, open := r.files[path]; !open {
			continue
		}
		if err := rf.f.Close(); err != nil {
			r.fail(path, 0, 0, nil, err)
		}
		delete(r.files, path)
	}
	for path, o := range r.outages {
		if err := o.cut(path); err != nil {
			log.Printf("WARN op=raw_log_cut_failed file=%s bytes=%d err=%v", path, o.torn, err)
		}
		if o.lost > 0 {
			log.Printf("op=raw_log_incomplete file=%s lost=%d", path, o.lost)
		}
		delete(r.outages, path)
	}
}

// fail counts lost packets of a file that does not work and sets the time of
// the next try. torn is the number of bytes the failed write has left at the
// end of the file, and failed describes that file. The first error of an outage
// is logged and the ones of the tries after it are not.
func (r *Raw) fail(path string, lost uint64, torn int64, failed fs.FileInfo, err error) {
	o := r.outages[path]
	if o == nil {
		o = &outage{}
		r.outages[path] = o
		r.failed[path] = true
		log.Printf("op=raw_log_write_failed file=%s action=retry err=%v", path, err)
	}
	r.lose(o, lost)
	o.retryAt = time.Now().Add(retryInterval)
	if torn > 0 {
		o.torn, o.failed = torn, failed
	}
	// A cut that fails is tried again before the next write.
	_ = o.cut(path)
}

func (r *Raw) lose(o *outage, packets uint64) {
	o.lost += packets
	r.lost.Add(packets)
}

// cut removes the torn bytes from the end of the file. Only whole lines are
// left then. It works on the path. A file opened for appending cannot be
// truncated on Windows.
func (o *outage) cut(path string) error {
	if o.torn == 0 {
		return nil
	}
	info, err := os.Stat(path)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	// The path can lead to another file by now, and another process can have
	// written behind the torn bytes. The end of the file is not theirs then.
	if err == nil && os.SameFile(info, o.failed) && info.Size() == o.failed.Size() {
		if err := os.Truncate(path, info.Size()-o.torn); err != nil {
			return err
		}
	}
	o.torn = 0
	return nil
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
