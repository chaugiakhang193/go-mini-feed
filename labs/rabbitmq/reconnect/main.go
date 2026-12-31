// Command reconnect compares two ways to get a broken setup back, once after
// an outage and once after a channel error.
//
// The outage scenario cuts the connection for -outage. One watcher dials
// three times, gives up and keeps receiving from the NotifyClose channel of
// the lost connection. The library has closed that channel, and a receive
// from it returns at once. The other watcher dials until it succeeds, with a
// pause that grows up to a limit, and registers a new NotifyClose channel.
//
// The leak scenario publishes to an exchange that does not exist. The broker
// answers with a 404 and closes the channel. The connection stays open. One
// publisher dials again and forgets the old connection, the other closes it
// first.
//
// Both scenarios dial through a TCP proxy in this process. It takes the
// broker away without a restart and counts the open connections.
//
// Run from the repository root with the local stack up (make up):
//
//	go run ./labs/rabbitmq/reconnect -scenario outage
//	go run ./labs/rabbitmq/reconnect -scenario leak
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/chaugiakhang193/go-mini-feed/internal/cli"
	"github.com/chaugiakhang193/go-mini-feed/labs/rabbitmq/internal/rmqlab"
)

const (
	firstPause = 100 * time.Millisecond
	maxPause   = 500 * time.Millisecond

	// attempts is how often the watcher that gives up dials. Its pauses add
	// up to 700 ms.
	attempts = 3

	// window is how long the outage scenario observes a watcher after the
	// broker is back.
	window = time.Second

	missingExchange = "lab_reconnect_missing"

	// ticksPerSecond is the unit of the CPU times in /proc/self/stat, 100 on
	// Linux for every architecture Go supports.
	ticksPerSecond = 100
)

// dialFunc opens a connection through the proxy.
type dialFunc func() (*amqp.Connection, error)

func main() {
	scenario := flag.String("scenario", "outage", "outage or leak")
	outage := flag.Duration("outage", 2*time.Second, "how long the outage scenario cuts the connection")
	count := flag.Int("n", 20, "channel errors in the leak scenario")
	if err := cli.Parse(); err != nil {
		log.Fatal(err)
	}

	var err error
	switch *scenario {
	case "outage":
		err = runOutage(*outage)
	case "leak":
		err = runLeak(*count)
	default:
		err = fmt.Errorf("-scenario must be outage or leak, got %q", *scenario)
	}
	if err != nil {
		log.Fatal(err)
	}
}

// watchFunc keeps conn alive until ctx ends. closed is registered on conn, and
// wakeups counts how often the watcher had something to do.
type watchFunc func(ctx context.Context, conn *amqp.Connection, closed <-chan *amqp.Error, dial dialFunc, wakeups *atomic.Uint64)

func runOutage(outage time.Duration) error {
	watchers := []struct {
		name  string
		watch watchFunc
	}{
		{"gives-up", watchAndGiveUp},
		{"keeps-dialing", watchAndKeepDialing},
	}
	for _, w := range watchers {
		if err := measureOutage(w.name, outage, w.watch); err != nil {
			return fmt.Errorf("%s: %w", w.name, err)
		}
	}
	return nil
}

// measureOutage starts one watcher, cuts its connection for outage and prints
// what it did in the window after the broker is back.
func measureOutage(name string, outage time.Duration, watch watchFunc) error {
	proxy, dial, err := rmqlab.ProxyBroker()
	if err != nil {
		return err
	}
	defer proxy.Close()
	conn, err := dial()
	if err != nil {
		return err
	}

	closed := notifyClose(conn)

	ctx, cancel := context.WithCancel(context.Background())
	var wakeups atomic.Uint64
	done := make(chan struct{})
	go func() {
		defer close(done)
		watch(ctx, conn, closed, dial, &wakeups)
	}()

	proxy.SetDown(true)
	time.Sleep(outage)
	proxy.SetDown(false)

	wakeupsBefore, cpuBefore, started := wakeups.Load(), cpuTime(), time.Now()
	time.Sleep(window)
	elapsed := time.Since(started)
	cpu := "unknown"
	if before, after := cpuBefore, cpuTime(); after > 0 {
		cpu = fmt.Sprintf("%.0f%%", 100*float64(after-before)/float64(elapsed))
	}
	fmt.Printf("watcher=%-13s outage=%s window=%s wakeups=%d cpu=%s connected=%t\n",
		name, outage, window, wakeups.Load()-wakeupsBefore, cpu, proxy.Open() > 0)

	cancel()
	<-done
	return nil
}

// watchAndGiveUp dials attempts times after a loss. When all of them fail it
// goes back to a NotifyClose channel that is closed for good.
func watchAndGiveUp(ctx context.Context, conn *amqp.Connection, closed <-chan *amqp.Error, dial dialFunc, wakeups *atomic.Uint64) {
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
		case _, ok := <-closed:
			wakeups.Add(1)
			if !ok {
				continue
			}
			pause := firstPause
			for range attempts {
				time.Sleep(pause)
				if next, err := dial(); err == nil {
					conn = next
					closed = notifyClose(conn)
					break
				}
				pause *= 2
			}
		}
	}
	conn.Close()
}

// watchAndKeepDialing dials until it succeeds and then waits on the
// NotifyClose channel of the new connection.
func watchAndKeepDialing(ctx context.Context, conn *amqp.Connection, closed <-chan *amqp.Error, dial dialFunc, wakeups *atomic.Uint64) {
	for {
		select {
		case <-ctx.Done():
			conn.Close()
			return
		case <-closed:
			wakeups.Add(1)
		}
		next, err := redial(ctx, dial, wakeups)
		if err != nil {
			return
		}
		conn, closed = next, notifyClose(next)
	}
}

func notifyClose(conn *amqp.Connection) <-chan *amqp.Error {
	return conn.NotifyClose(make(chan *amqp.Error, 1))
}

// redial returns an error only when ctx has ended.
func redial(ctx context.Context, dial dialFunc, wakeups *atomic.Uint64) (*amqp.Connection, error) {
	for pause := firstPause; ; pause = min(2*pause, maxPause) {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(pause):
			wakeups.Add(1)
		}
		if conn, err := dial(); err == nil {
			return conn, nil
		}
	}
}

func runLeak(count int) error {
	for _, closeOld := range []bool{false, true} {
		if err := measureLeak(count, closeOld); err != nil {
			return fmt.Errorf("close_old=%t: %w", closeOld, err)
		}
	}
	return nil
}

// measureLeak causes count channel errors, dials again after each and prints
// the number of open connections.
func measureLeak(count int, closeOld bool) error {
	proxy, dial, err := rmqlab.ProxyBroker()
	if err != nil {
		return err
	}
	// The close of the proxy also ends the connections that were left open.
	defer proxy.Close()

	conn, err := dial()
	if err != nil {
		return err
	}
	for range count {
		if err := publishToMissingExchange(conn); err != nil {
			return err
		}
		if closeOld {
			if err := conn.Close(); err != nil {
				return err
			}
		}
		if conn, err = dial(); err != nil {
			return err
		}
	}
	// The proxy learns about a close a moment after the client.
	time.Sleep(200 * time.Millisecond)
	open := proxy.Open()
	fmt.Printf("close_old=%-5t channel_errors=%d open_connections=%d\n", closeOld, count, open)
	return conn.Close()
}

// publishToMissingExchange returns nil once the broker has closed the channel
// with a 404.
func publishToMissingExchange(conn *amqp.Connection) error {
	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	closed := ch.NotifyClose(make(chan *amqp.Error, 1))
	if err := ch.PublishWithContext(context.Background(), missingExchange, "", false, false, amqp.Publishing{Body: []byte("x")}); err != nil {
		return err
	}
	select {
	case reason := <-closed:
		if reason == nil || reason.Code != amqp.NotFound {
			return fmt.Errorf("channel closed with %v, want a 404", reason)
		}
		return nil
	case <-time.After(5 * time.Second):
		return errors.New("the broker did not close the channel")
	}
}

// cpuTime returns the CPU time this process has used, or 0 where /proc does
// not exist.
func cpuTime() time.Duration {
	stat, err := os.ReadFile("/proc/self/stat")
	if err != nil {
		return 0
	}
	used, err := parseCPUTime(string(stat))
	if err != nil {
		return 0
	}
	return used
}

// parseCPUTime adds the user and system time in the format of
// /proc/<pid>/stat, see proc_pid_stat(5). They are fields 14 and 15. The name
// in field 2 can contain spaces and ends with the last closing parenthesis.
func parseCPUTime(stat string) (time.Duration, error) {
	fields := strings.Fields(stat[strings.LastIndexByte(stat, ')')+1:])
	if len(fields) < 13 {
		return 0, fmt.Errorf("%d fields after the name, want at least 13", len(fields))
	}
	var ticks int64
	for _, field := range fields[11:13] {
		n, err := strconv.ParseInt(field, 10, 64)
		if err != nil {
			return 0, err
		}
		ticks += n
	}
	return time.Duration(ticks) * time.Second / ticksPerSecond, nil
}
