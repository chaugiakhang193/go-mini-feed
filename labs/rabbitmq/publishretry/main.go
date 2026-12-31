// Command publishretry compares two answers to a failed publish while the
// broker is out of reach.
//
// Messages arrive at a fixed rate in a queue in memory with room for a fixed
// number of them. One goroutine takes them out and publishes them one by one.
// The connection is cut for -outage in the middle of the run. One publisher
// makes three attempts per message with a fixed pause and then goes on to the
// next message. The other one keeps the message and tries until it is
// confirmed, with a pause that grows up to a limit. A message that finds the
// queue full is dropped in both cases.
//
// Both publishers run with a queue that has room for the whole outage and
// with one that is too short for it. Every message is accounted for. It
// arrived, it was lost by the publisher or it was dropped at the full queue.
//
// The publishers dial through a TCP proxy in this process, which takes the
// broker away without a restart.
//
// Run from the repository root with the local stack up (make up):
//
//	go run ./labs/rabbitmq/publishretry
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"strconv"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/chaugiakhang193/go-mini-feed/internal/cli"
	"github.com/chaugiakhang193/go-mini-feed/labs/rabbitmq/internal/rmqlab"
)

const (
	queue = "lab_publish_retry"

	// attempts and fixedPause belong to the publisher that gives up.
	attempts   = 3
	fixedPause = 40 * time.Millisecond

	// firstPause and maxPause belong to the publisher that keeps trying.
	firstPause = 25 * time.Millisecond
	maxPause   = 400 * time.Millisecond

	// confirmLimit is how long one attempt waits for its confirm.
	confirmLimit = time.Second

	// runLimit ends a run whose broker does not come back.
	runLimit = 30 * time.Second

	// idle is how long an empty queue is read before it counts as drained.
	idle = 500 * time.Millisecond
)

func main() {
	count := flag.Int("count", 1000, "messages of one run")
	rate := flag.Int("rate", 250, "messages per second")
	outage := flag.Duration("outage", 2*time.Second, "how long the connection is cut, starting after a quarter of the messages")
	short := flag.Int("short", 100, "room in the short queue")
	if err := cli.Parse(); err != nil {
		log.Fatal(err)
	}
	if *count <= 0 || *rate <= 0 || *short <= 0 {
		log.Fatal("-count, -rate and -short must be positive")
	}

	conn, err := rmqlab.Dial()
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()
	publishers := []struct {
		name  string
		retry retryFunc
	}{
		{"gives-up", giveUp},
		{"keeps-trying", keepTrying},
	}
	for _, room := range []int{*count, *short} {
		for _, p := range publishers {
			if err := measure(conn, p.name, p.retry, *count, *rate, room, *outage); err != nil {
				log.Fatalf("%s room=%d: %v", p.name, room, err)
			}
		}
	}
}

// retryFunc calls publish until it returns nil or the publisher stops trying,
// and returns the last error.
type retryFunc func(ctx context.Context, publish func() error) error

// giveUp makes a fixed number of attempts with a fixed pause between them.
func giveUp(ctx context.Context, publish func() error) error {
	err := publish()
	for range attempts - 1 {
		if err == nil {
			break
		}
		if waitErr := wait(ctx, fixedPause); waitErr != nil {
			return waitErr
		}
		err = publish()
	}
	return err
}

// keepTrying returns an error only when ctx has ended.
func keepTrying(ctx context.Context, publish func() error) error {
	for pause := firstPause; publish() != nil; pause = min(2*pause, maxPause) {
		if err := wait(ctx, pause); err != nil {
			return err
		}
	}
	return nil
}

func wait(ctx context.Context, pause time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(pause):
		return nil
	}
}

// measure sends one stream through a cut connection and prints what became of
// the messages.
func measure(direct *amqp.Connection, name string, retry retryFunc, count, rate, room int, outage time.Duration) error {
	if err := setUp(direct); err != nil {
		return err
	}
	proxy, dial, err := rmqlab.ProxyBroker()
	if err != nil {
		return err
	}
	defer proxy.Close()
	l := &link{dial: dial}
	defer l.close()
	ctx, cancel := context.WithTimeout(context.Background(), runLimit)
	defer cancel()
	// The first dial happens before the stream starts.
	if err := l.open(); err != nil {
		return err
	}

	back := make(chan time.Time, 1)
	cutAfter := time.Duration(count/4) * time.Second / time.Duration(rate)
	go func() {
		time.Sleep(cutAfter)
		proxy.SetDown(true)
		time.Sleep(outage)
		proxy.SetDown(false)
		back <- time.Now()
	}()

	waiting := make(chan int, room)
	result := make(chan published, 1)
	go func() {
		result <- publishAll(ctx, waiting, back, func(seq int) error {
			return retry(ctx, func() error { return l.publish(ctx, seq) })
		})
	}()

	var dropped []int
	longest := 0
	start := time.Now()
	for seq := 1; seq <= count; seq++ {
		time.Sleep(time.Until(start.Add(time.Duration(seq-1) * time.Second / time.Duration(rate))))
		select {
		case waiting <- seq:
			longest = max(longest, len(waiting))
		default:
			dropped = append(dropped, seq)
		}
	}
	close(waiting)
	p := <-result
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("the run did not end within %s: %w", runLimit, err)
	}

	arrived, err := drain(direct)
	if err != nil {
		return err
	}
	t := account(count, arrived, p.failed, dropped)
	caughtUp := "never"
	if p.caughtUp > 0 {
		caughtUp = strconv.FormatInt(p.caughtUp.Milliseconds(), 10)
	}
	fmt.Printf("publisher=%-12s room=%-4d sent=%d arrived=%d lost=%d dropped=%d repeated=%d longest_queue=%d caught_up_ms=%s balanced=%t\n",
		name, room, count, t.arrived, t.lost, t.dropped, t.repeated, longest, caughtUp, t.balanced)
	return nil
}

// published is what publishAll did with the messages it took.
type published struct {
	// failed has the messages whose publish returned an error.
	failed []int
	// caughtUp is the time from the return of the broker to the first moment
	// with nothing left to send. It is 0 when that moment did not come.
	caughtUp time.Duration
}

// publishAll calls publish for every message until waiting is closed. back
// gets the time at which the broker returns.
func publishAll(ctx context.Context, waiting <-chan int, back <-chan time.Time, publish func(seq int) error) published {
	var p published
	var returned time.Time
	for seq := range waiting {
		if err := publish(seq); err != nil {
			p.failed = append(p.failed, seq)
		}
		if returned.IsZero() {
			select {
			case returned = <-back:
			default:
			}
		}
		if !returned.IsZero() && p.caughtUp == 0 && len(waiting) == 0 {
			p.caughtUp = time.Since(returned)
		}
	}
	return p
}

// link publishes on one connection and opens it again after a loss.
type link struct {
	dial func() (*amqp.Connection, error)
	conn *amqp.Connection
	ch   *amqp.Channel
}

func (l *link) open() error {
	conn, err := l.dial()
	if err != nil {
		return err
	}
	ch, err := conn.Channel()
	if err == nil {
		err = ch.Confirm(false)
	}
	if err != nil {
		conn.Close()
		return err
	}
	l.conn, l.ch = conn, ch
	return nil
}

func (l *link) close() {
	if l.conn != nil {
		l.conn.Close()
	}
	l.conn, l.ch = nil, nil
}

// publish makes one attempt. It returns nil once the broker has confirmed the
// message.
func (l *link) publish(ctx context.Context, seq int) error {
	if l.conn == nil {
		if err := l.open(); err != nil {
			return err
		}
	}
	err := l.publishAndConfirm(ctx, seq)
	if err != nil {
		l.close()
	}
	return err
}

func (l *link) publishAndConfirm(ctx context.Context, seq int) error {
	confirm, err := l.ch.PublishWithDeferredConfirmWithContext(ctx, "", queue, false, false, amqp.Publishing{Body: []byte(strconv.Itoa(seq))})
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, confirmLimit)
	defer cancel()
	acked, err := confirm.WaitContext(ctx)
	if err != nil {
		return err
	}
	if !acked {
		return errors.New("not confirmed")
	}
	return nil
}

func setUp(conn *amqp.Connection) error {
	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	defer ch.Close()
	if _, err := ch.QueueDelete(queue, false, false, false); err != nil {
		return err
	}
	_, err = ch.QueueDeclare(queue, true, false, false, false, nil)
	return err
}

// drain reads the queue until no message has arrived for idle.
func drain(conn *amqp.Connection) ([]int, error) {
	ch, err := conn.Channel()
	if err != nil {
		return nil, err
	}
	defer ch.Close()
	deliveries, err := ch.Consume(queue, "", true, false, false, false, nil)
	if err != nil {
		return nil, err
	}
	var got []int
	for {
		select {
		case d, ok := <-deliveries:
			if !ok {
				return nil, errors.New("the broker closed the channel")
			}
			seq, err := strconv.Atoi(string(d.Body))
			if err != nil {
				return nil, err
			}
			got = append(got, seq)
		case <-time.After(idle):
			return got, nil
		}
	}
}

type totals struct {
	arrived, lost, dropped, repeated int
	balanced                         bool
}

// account sorts the messages 1 to count by what became of them. A message
// whose publish failed can still have arrived when only its confirm was cut
// off, and counts as arrived. balanced is false when a message is in none of
// the three groups.
func account(count int, arrived, failed, dropped []int) totals {
	t := totals{dropped: len(dropped)}
	seen := make(map[int]bool, count)
	for _, seq := range arrived {
		if seen[seq] {
			t.repeated++
			continue
		}
		seen[seq] = true
		t.arrived++
	}
	for _, seq := range failed {
		if !seen[seq] {
			t.lost++
		}
	}
	t.balanced = t.arrived+t.lost+t.dropped == count
	return t
}
