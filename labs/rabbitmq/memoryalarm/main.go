// Command memoryalarm compares two publishers while the broker blocks them
// because of a memory alarm.
//
// RabbitMQ stops reading from connections that publish while the alarm is on.
// A publish still returns nil, since the bytes fit into the buffers of the
// socket. The first publisher looks at that error only. The second one
// listens to NotifyBlocked, waits for the confirm of each message with a limit
// and keeps the messages that are due while it is blocked. Waiting for the
// confirm is enough to hold them, and the notice carries the reason. RabbitMQ
// 4.3.6 sends the notice only to a connection that publishes during the alarm,
// and one message is on its way by then.
//
// The program does not raise the alarm. It waits until the broker reports one,
// offers -count messages to both publishers during -window, prints what they
// know and what the queues hold, waits for the end of the alarm and prints the
// queues again. The alarm has to stay on for the whole window.
//
// Run from the repository root with the local stack up (make up):
//
//	go run ./labs/rabbitmq/memoryalarm
//
// and raise and clear the alarm in a second terminal. RabbitMQ 4.3.6 starts
// with a watermark of 0.6:
//
//	docker exec go-mini-feed-rabbitmq-1 rabbitmqctl set_vm_memory_high_watermark absolute 1MB
//	sleep 8
//	docker exec go-mini-feed-rabbitmq-1 rabbitmqctl set_vm_memory_high_watermark 0.6
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/chaugiakhang193/go-mini-feed/internal/cli"
	"github.com/chaugiakhang193/go-mini-feed/labs/rabbitmq/internal/rmqlab"
)

const (
	errorQueue   = "lab_memory_alarm_error"
	confirmQueue = "lab_memory_alarm_confirm"

	// probeKey has no queue. The broker drops the probes.
	probeKey   = "lab_memory_alarm_probe"
	probePause = 100 * time.Millisecond

	// confirmLimit is how long a confirm may take before it counts as
	// overdue.
	confirmLimit = time.Second

	// alarmLimit is how long the program waits for the alarm and for its end.
	alarmLimit = time.Minute

	// settle is how long the messages may take to reach the queue after the
	// alarm.
	settle = 10 * time.Second
)

func main() {
	count := flag.Int("count", 300, "messages for each publisher during the alarm")
	window := flag.Duration("window", 3*time.Second, "time over which the messages are due")
	if err := cli.Parse(); err != nil {
		log.Fatal(err)
	}
	if *count <= 0 || *window <= 0 {
		log.Fatal("-count and -window must be positive")
	}
	if err := run(*count, *window); err != nil {
		log.Fatal(err)
	}
}

func run(count int, window time.Duration) error {
	// This connection never publishes, and the broker keeps reading from it.
	observer, err := rmqlab.Dial()
	if err != nil {
		return err
	}
	defer hangUp(observer)
	inspect, err := observer.Channel()
	if err != nil {
		return err
	}
	for _, queue := range []string{errorQueue, confirmQueue} {
		if _, err := inspect.QueueDelete(queue, false, false, false); err != nil {
			return err
		}
		if _, err := inspect.QueueDeclare(queue, true, false, false, false, nil); err != nil {
			return err
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*alarmLimit+window)
	defer cancel()
	plainConn, plainCh, err := openPublisher()
	if err != nil {
		return err
	}
	defer hangUp(plainConn)
	plain := &errorPublisher{send: func(seq int) error {
		return plainCh.PublishWithContext(ctx, "", errorQueue, false, false, message(seq))
	}}

	carefulConn, carefulCh, err := openPublisher()
	if err != nil {
		return err
	}
	defer hangUp(carefulConn)
	if err := carefulCh.Confirm(false); err != nil {
		return err
	}
	careful := &confirmPublisher{
		blocked: newGate(carefulConn.NotifyBlocked(make(chan amqp.Blocking, 1))),
		send: func(seq int) (confirmation, error) {
			return carefulCh.PublishWithDeferredConfirmWithContext(ctx, "", confirmQueue, false, false, message(seq))
		},
	}

	probeConn, probeCh, err := openPublisher()
	if err != nil {
		return err
	}
	defer hangUp(probeConn)
	alarm := probeConn.NotifyBlocked(make(chan amqp.Blocking, 1))
	fmt.Printf("waiting up to %s for a memory alarm\n", alarmLimit)
	reason, err := waitForAlarm(ctx, probeCh, alarm)
	if err != nil {
		return err
	}
	fmt.Printf("alarm=on reason=%q\n", reason)

	var publishers sync.WaitGroup
	var plainErr, carefulErr error
	plainDue, carefulDue := make(chan int, count), make(chan int, count)
	publishers.Go(func() { plainErr = plain.run(plainDue) })
	publishers.Go(func() { carefulErr = careful.run(ctx, carefulDue) })
	start := time.Now()
	for seq := 1; seq <= count; seq++ {
		plainDue <- seq
		carefulDue <- seq
		time.Sleep(time.Until(start.Add(time.Duration(seq) * window / time.Duration(count))))
	}
	close(plainDue)
	close(carefulDue)
	select {
	case <-alarm:
		return errors.New("the alarm ended before the window did")
	default:
	}
	if err := report(inspect, "on", count, plain, careful); err != nil {
		return err
	}

	select {
	case <-alarm:
	case <-time.After(alarmLimit):
		return fmt.Errorf("the alarm is still on after %s", alarmLimit)
	}
	publishers.Wait()
	if err := errors.Join(plainErr, carefulErr); err != nil {
		return err
	}
	for _, queue := range []string{errorQueue, confirmQueue} {
		if _, err := rmqlab.WaitDepth(inspect, queue, count, settle); err != nil {
			return err
		}
	}
	return report(inspect, "off", count, plain, careful)
}

func openPublisher() (*amqp.Connection, *amqp.Channel, error) {
	conn, err := rmqlab.Dial()
	if err != nil {
		return nil, nil, err
	}
	ch, err := conn.Channel()
	if err != nil {
		hangUp(conn)
		return nil, nil, err
	}
	return conn, ch, nil
}

// hangUp closes conn. The broker does not read the close request of a blocked
// connection, and Close would wait for the answer until the alarm ends.
func hangUp(conn *amqp.Connection) {
	conn.CloseDeadline(time.Now().Add(time.Second))
}

func message(seq int) amqp.Publishing {
	return amqp.Publishing{Body: []byte(strconv.Itoa(seq))}
}

// waitForAlarm publishes until the broker reports that it blocks the
// connection, and returns the reason it gives.
func waitForAlarm(ctx context.Context, ch *amqp.Channel, alarm <-chan amqp.Blocking) (string, error) {
	timeout := time.After(alarmLimit)
	for {
		if err := ch.PublishWithContext(ctx, "", probeKey, false, false, amqp.Publishing{}); err != nil {
			return "", err
		}
		select {
		case change, ok := <-alarm:
			if !ok {
				return "", errors.New("the connection of the probe closed")
			}
			if change.Active {
				return change.Reason, nil
			}
		case <-timeout:
			return "", fmt.Errorf("no memory alarm within %s", alarmLimit)
		case <-time.After(probePause):
		}
	}
}

func report(ch *amqp.Channel, alarm string, due int, plain *errorPublisher, careful *confirmPublisher) error {
	errorDepth, err := rmqlab.Depth(ch, errorQueue)
	if err != nil {
		return err
	}
	confirmDepth, err := rmqlab.Depth(ch, confirmQueue)
	if err != nil {
		return err
	}
	returnedNil := careful.returnedNil.Load()
	fmt.Printf("alarm=%-3s publisher=checks-error  due=%d publish_nil=%d queue_depth=%d\n",
		alarm, due, plain.returnedNil.Load(), errorDepth)
	fmt.Printf("alarm=%-3s publisher=waits-confirm due=%d publish_nil=%d confirmed=%d overdue=%d held=%d blocked=%t queue_depth=%d\n",
		alarm, due, returnedNil, careful.confirmed.Load(), careful.overdue.Load(), int64(due)-returnedNil, careful.blocked.isClosed(), confirmDepth)
	return nil
}

// errorPublisher takes a nil error from send as success.
type errorPublisher struct {
	send        func(seq int) error
	returnedNil atomic.Int64
}

func (p *errorPublisher) run(due <-chan int) error {
	for seq := range due {
		if err := p.send(seq); err != nil {
			return err
		}
		p.returnedNil.Add(1)
	}
	return nil
}

// confirmation is the part of amqp.DeferredConfirmation the publisher uses.
type confirmation interface {
	WaitContext(ctx context.Context) (bool, error)
}

// confirmPublisher sends one message at a time and only while the broker does
// not block.
type confirmPublisher struct {
	blocked     *gate
	send        func(seq int) (confirmation, error)
	returnedNil atomic.Int64
	confirmed   atomic.Int64
	overdue     atomic.Int64
}

func (p *confirmPublisher) run(ctx context.Context, due <-chan int) error {
	for seq := range due {
		if err := p.blocked.wait(ctx); err != nil {
			return err
		}
		confirm, err := p.send(seq)
		if err != nil {
			return err
		}
		p.returnedNil.Add(1)
		if err := p.waitConfirm(ctx, confirm); err != nil {
			return fmt.Errorf("message %d: %w", seq, err)
		}
	}
	return nil
}

// waitConfirm counts a confirm that takes longer than confirmLimit and goes on
// waiting for it. Sending the message again would put it into the queue twice
// once the alarm ends.
func (p *confirmPublisher) waitConfirm(ctx context.Context, confirm confirmation) error {
	limited, cancel := context.WithTimeout(ctx, confirmLimit)
	defer cancel()
	acked, err := confirm.WaitContext(limited)
	if err != nil {
		p.overdue.Add(1)
		acked, err = confirm.WaitContext(ctx)
	}
	if err != nil {
		return err
	}
	if !acked {
		return errors.New("not confirmed")
	}
	p.confirmed.Add(1)
	return nil
}

// gate is closed while the broker blocks a connection.
type gate struct {
	mu     sync.Mutex
	opened chan struct{} // nil while the gate is open
}

// newGate follows changes until the connection closes that channel.
func newGate(changes <-chan amqp.Blocking) *gate {
	g := &gate{}
	go func() {
		for change := range changes {
			g.set(change.Active)
		}
	}()
	return g
}

func (g *gate) set(closed bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	switch {
	case closed && g.opened == nil:
		g.opened = make(chan struct{})
	case !closed && g.opened != nil:
		close(g.opened)
		g.opened = nil
	}
}

func (g *gate) isClosed() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.opened != nil
}

// wait returns once the gate is open.
func (g *gate) wait(ctx context.Context) error {
	g.mu.Lock()
	opened := g.opened
	g.mu.Unlock()
	if opened == nil {
		return nil
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-opened:
		return nil
	}
}
