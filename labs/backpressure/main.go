// Command backpressure measures where packets go when the gateway publisher
// is slower than the feed, and when the gateway stops with packets queued.
//
// The lab runs gateway.Run against a broker that sleeps for every publish and
// records what it gets. It reads the socket with the multicast.Listener of the
// gateway, or with one that waits for room in the queue. A sender feeds the
// listener over a UDP unicast socket on 127.0.0.1. The kernel drops datagrams
// from a full receive buffer the same way on a unicast and a multicast socket.
// Each payload is seq=<n>, numbered from 1. The gateway forwards the bytes
// unchanged and needs no FIX.
//
// The result is one key=value line on stdout. The gateway logs its own lines
// on stderr.
package main

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/chaugiakhang193/go-mini-feed/internal/broker"
	"github.com/chaugiakhang193/go-mini-feed/internal/cli"
	"github.com/chaugiakhang193/go-mini-feed/internal/gateway"
	"github.com/chaugiakhang193/go-mini-feed/internal/multicast"
)

const (
	scenarioSlow = "slow"
	scenarioStop = "stop"

	listenerDrops = "drops"
	listenerWaits = "waits"

	// group is the only group of the lab. Its route is never used by the
	// broker below.
	group = "lab"

	// readDeadline bounds how long the listener takes to notice the end of
	// its context.
	readDeadline = 100 * time.Millisecond

	// settle is how long the slow scenario waits after the last datagram,
	// for the listener to read what the kernel still holds.
	settle = time.Second

	// procNetUDP is the Linux table of UDP sockets. Its last column counts
	// the datagrams the kernel dropped for each socket.
	procNetUDP = "/proc/net/udp"
)

// options are the flags of one run.
type options struct {
	scenario  string
	listener  string
	rate      int
	count     int
	delay     time.Duration
	queue     int
	rcvbuf    int
	drain     time.Duration
	stopAfter time.Duration
}

// result is what one run counted.
type result struct {
	sent          uint64
	listenerRead  uint64
	read          uint64
	published     uint64
	unpublished   uint64
	appDropped    uint64
	kernelDropped uint64
	kernelKnown   bool
	unread        uint64
	gaps          uint64
	stop          time.Duration
}

func main() {
	var o options
	flag.StringVar(&o.scenario, "scenario", scenarioSlow, "slow (send -count packets, then stop) or stop (stop after -stop-after while sending)")
	flag.StringVar(&o.listener, "listener", listenerDrops, "what the listener does with a packet that finds the queue full: drops (the gateway) or waits")
	flag.IntVar(&o.rate, "rate", 2000, "datagrams per second")
	flag.IntVar(&o.count, "count", 10000, "datagrams to send, an upper bound in the stop scenario")
	flag.DurationVar(&o.delay, "delay", time.Millisecond, "time the broker takes for each publish")
	flag.IntVar(&o.queue, "queue", 1000, "capacity of the gateway queue")
	flag.IntVar(&o.rcvbuf, "rcvbuf", 65536, "receive buffer requested for the socket, in bytes")
	flag.DurationVar(&o.drain, "drain", 3*time.Second, "time the publisher gets to send what is queued at the stop")
	flag.DurationVar(&o.stopAfter, "stop-after", 2*time.Second, "when the stop scenario stops the gateway")
	if err := cli.Parse(); err != nil {
		log.Fatal(err)
	}

	if err := o.validate(); err != nil {
		log.Fatal(err)
	}
	r, err := run(o)
	if err != nil {
		log.Fatalf("op=backpressure_failed err=%v", err)
	}
	fmt.Println(r.line(o))
}

// validate rejects flags the run cannot use.
func (o options) validate() error {
	if o.scenario != scenarioSlow && o.scenario != scenarioStop {
		return fmt.Errorf("-scenario %q: want %s or %s", o.scenario, scenarioSlow, scenarioStop)
	}
	if o.listener != listenerDrops && o.listener != listenerWaits {
		return fmt.Errorf("-listener %q: want %s or %s", o.listener, listenerDrops, listenerWaits)
	}
	if o.rate <= 0 || o.count <= 0 || o.queue <= 0 || o.rcvbuf <= 0 {
		return errors.New("-rate, -count, -queue and -rcvbuf must be positive")
	}
	if o.delay < 0 || o.drain < 0 || o.stopAfter < 0 {
		return errors.New("-delay, -drain and -stop-after must not be negative")
	}
	return nil
}

// run feeds one gateway and counts where every datagram ended up.
func run(o options) (result, error) {
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		return result{}, err
	}
	defer conn.Close()
	if err := conn.SetReadBuffer(o.rcvbuf); err != nil {
		return result{}, err
	}
	port := conn.LocalAddr().(*net.UDPAddr).Port

	b := &slowBroker{delay: o.delay}
	cfg := gateway.Config{
		QueueSize:    o.queue,
		DrainTimeout: o.drain,
		Routes:       map[string]gateway.Route{group: {Exchange: "lab", RoutingKey: "lab"}},
	}
	var reads readCounter
	var source gateway.Source = multicast.NewListener(group, conn, readDeadline, &reads)
	if o.listener == listenerWaits {
		source = &waitingListener{conn: conn, reads: &reads}
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	type outcome struct {
		stats gateway.Stats
		err   error
	}
	done := make(chan outcome, 1)
	go func() {
		stats, err := gateway.Run(ctx, b, cfg, []gateway.Source{source})
		done <- outcome{stats, err}
	}()

	sendCtx, stopSending := context.WithCancel(context.Background())
	defer stopSending()
	var sent atomic.Uint64
	sender := make(chan error, 1)
	go func() { sender <- send(sendCtx, port, o.rate, o.count, &sent) }()

	if o.scenario == scenarioSlow {
		if err := <-sender; err != nil {
			return result{}, err
		}
		time.Sleep(settle)
	} else {
		time.Sleep(o.stopAfter)
	}

	stopping := time.Now()
	stopSending()
	cancel()
	if o.scenario == scenarioStop {
		if err := <-sender; err != nil {
			return result{}, err
		}
	}
	out := <-done
	stop := time.Since(stopping)
	if out.err != nil {
		return result{}, out.err
	}

	unread, err := drainSocket(conn)
	if err != nil {
		return result{}, err
	}
	r := result{
		sent:         sent.Load(),
		listenerRead: reads.n.Load(),
		published:    uint64(len(b.seqs)),
		unpublished:  out.stats.Unpublished,
		unread:       unread,
		gaps:         gaps(b.seqs),
		stop:         stop,
	}
	for _, n := range out.stats.Packets {
		r.read += n
	}
	for _, n := range out.stats.Dropped {
		r.appDropped += n
	}
	if r.published != out.stats.Published {
		return result{}, fmt.Errorf("broker got %d packets, gateway reports %d published", r.published, out.stats.Published)
	}
	if f, err := os.Open(procNetUDP); err == nil {
		r.kernelDropped, r.kernelKnown, err = udpDrops(f, port)
		f.Close()
		if err != nil {
			return result{}, err
		}
	}
	return r, nil
}

// send writes count datagrams to port at rate per second, or fewer when ctx
// ends first. It waits only while it is ahead of the schedule. A wait that
// overshoots does not lower the average rate.
func send(ctx context.Context, port, rate, count int, sent *atomic.Uint64) error {
	conn, err := net.DialUDP("udp4", nil, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: port})
	if err != nil {
		return err
	}
	defer conn.Close()
	interval := time.Second / time.Duration(rate)
	timer := time.NewTimer(interval)
	defer timer.Stop()
	start := time.Now()
	for i := 1; i <= count; i++ {
		if wait := time.Until(start.Add(time.Duration(i-1) * interval)); wait > 0 {
			timer.Reset(wait)
			select {
			case <-ctx.Done():
				return nil
			case <-timer.C:
			}
		}
		if ctx.Err() != nil {
			return nil
		}
		if _, err := conn.Write([]byte("seq=" + strconv.Itoa(i))); err != nil {
			return fmt.Errorf("send seq %d: %w", i, err)
		}
		sent.Add(1)
	}
	return nil
}

// drainSocket counts the datagrams left in the receive buffer after the
// listener has stopped. Nobody reads them, and the kernel frees them with
// the socket.
func drainSocket(conn *net.UDPConn) (uint64, error) {
	buf := make([]byte, 64)
	var n uint64
	for {
		if err := conn.SetReadDeadline(time.Now().Add(50 * time.Millisecond)); err != nil {
			return n, err
		}
		if _, err := conn.Read(buf); err != nil {
			if errors.Is(err, os.ErrDeadlineExceeded) {
				return n, nil
			}
			return n, err
		}
		n++
	}
}

// readCounter counts the datagrams the listener reads. The listener records
// a datagram before it queues it.
type readCounter struct {
	n atomic.Uint64
}

func (c *readCounter) Record(multicast.Packet) bool {
	c.n.Add(1)
	return true
}

// waitingListener reads like multicast.Listener and then waits until the queue
// has room. It reads nothing in the meantime.
type waitingListener struct {
	conn  *net.UDPConn
	reads *readCounter
}

func (l *waitingListener) Group() string { return group }

// Dropped returns 0. The packets that get lost never reach the process.
func (l *waitingListener) Dropped() uint64 { return 0 }

func (l *waitingListener) Run(ctx context.Context, out chan<- multicast.Packet) error {
	buf := make([]byte, 2048)
	for ctx.Err() == nil {
		if err := l.conn.SetReadDeadline(time.Now().Add(readDeadline)); err != nil {
			return err
		}
		n, err := l.conn.Read(buf)
		if errors.Is(err, os.ErrDeadlineExceeded) {
			continue
		}
		if err != nil {
			return err
		}
		p := multicast.Packet{Group: group, ReceivedAt: time.Now().UTC(), Data: bytes.Clone(buf[:n])}
		l.reads.Record(p)
		select {
		case out <- p:
		case <-ctx.Done():
		}
	}
	return nil
}

// slowBroker sleeps for delay on every publish and records the sequence
// number of each payload. Only the publisher goroutine of gateway.Run calls
// Publish. seqs is read after Run has returned.
type slowBroker struct {
	delay time.Duration
	seqs  []uint64
}

func (b *slowBroker) DeclareExchange(context.Context, string) error { return nil }

// Publish returns the error of ctx when ctx ends before delay has passed.
// A drain that runs out ends the publishes this way.
func (b *slowBroker) Publish(ctx context.Context, e broker.Envelope) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	t := time.NewTimer(b.delay)
	defer t.Stop()
	select {
	case <-t.C:
	case <-ctx.Done():
		return ctx.Err()
	}
	seq, err := parseSeq(e.Body)
	if err != nil {
		return err
	}
	b.seqs = append(b.seqs, seq)
	return nil
}

// Sync has nothing to wait for. The delay of Publish stands for the confirm.
func (b *slowBroker) Sync(context.Context) error { return nil }

func (b *slowBroker) Close() error { return nil }

// parseSeq reads the number of a seq=<n> payload.
func parseSeq(body []byte) (uint64, error) {
	digits, ok := bytes.CutPrefix(body, []byte("seq="))
	if !ok {
		return 0, fmt.Errorf("payload %q has no seq= prefix", body)
	}
	return strconv.ParseUint(string(digits), 10, 64)
}

// gaps counts the sequence numbers missing from seqs between 1 and the
// largest number in it. seqs holds increasing numbers in the order they were
// published. Numbers lost after the last published one are not gaps.
func gaps(seqs []uint64) uint64 {
	var missing, prev uint64
	for _, s := range seqs {
		if s > prev+1 {
			missing += s - prev - 1
		}
		prev = s
	}
	return missing
}

// udpDrops returns the drops column of the line of table whose local port is
// port. table has the format of /proc/net/udp. The second field of a line is
// the local address as hex IP:port, and the last field is drops. The header
// line of the kernel names the last column drops. It returns false when no
// line matches.
func udpDrops(table io.Reader, port int) (uint64, bool, error) {
	want := fmt.Sprintf(":%04X", port)
	sc := bufio.NewScanner(table)
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		if len(fields) < 13 || !strings.HasSuffix(fields[1], want) {
			continue
		}
		drops, err := strconv.ParseUint(fields[len(fields)-1], 10, 64)
		if err != nil {
			return 0, false, fmt.Errorf("drops of port %d: %w", port, err)
		}
		return drops, true, nil
	}
	return 0, false, sc.Err()
}

// balanced reports whether every sent datagram is accounted for. A datagram
// is published, left unpublished at the stop, dropped by the gateway, dropped
// by the kernel or still unread in the socket at the stop.
func balanced(r result) bool {
	return r.sent == r.published+r.unpublished+r.appDropped+r.kernelDropped+r.unread
}

// held counts the datagrams the listener read that neither reached the queue
// nor were counted as dropped. A listener that stops while it waits for room
// in the queue loses the datagram it holds.
func held(r result) uint64 {
	return r.listenerRead - r.read - r.appDropped
}

// line formats r as the result line of the lab.
func (r result) line(o options) string {
	kernel, even := "unknown", "unknown"
	if r.kernelKnown {
		kernel = strconv.FormatUint(r.kernelDropped, 10)
		even = strconv.FormatBool(balanced(r))
	}
	return fmt.Sprintf("op=backpressure_result scenario=%s listener=%s sent=%d read=%d published=%d unpublished=%d app_dropped=%d kernel_dropped=%s unread=%d held=%d gaps=%d balanced=%s stop_ms=%d",
		o.scenario, o.listener, r.sent, r.read, r.published, r.unpublished, r.appDropped, kernel, r.unread, held(r), r.gaps, even, r.stop.Milliseconds())
}
