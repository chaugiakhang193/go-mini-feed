// Command replicafanout measures two ways to copy a stream to a second
// broker, and what an exchange that only the first broker has does to the
// copy.
//
// The order scenario sends numbered messages with -limit of them in flight at
// most, and drops a message that finds no room. The pool gives every message
// a goroutine of its own. The queue has one goroutine that publishes from a
// channel. Both use one AMQP channel. The lab counts the messages that reach
// the broker behind a newer one.
//
// The missing scenario sends every 200th message to a second exchange. When
// the broker does not have it, it closes the channel with a 404. The messages
// written before the publisher notices are gone, whichever exchange they were
// for. In the second run the exchange is declared first.
//
// Run from the repository root with the local stack up (make up):
//
//	go run ./labs/rabbitmq/replicafanout -scenario order
//	go run ./labs/rabbitmq/replicafanout -scenario missing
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
	commonExchange = "lab_fanout_common"
	rareExchange   = "lab_fanout_rare"
	queue          = "lab_fanout"

	// rareEvery is the distance between two messages for rareExchange.
	rareEvery = 200

	// idle is how long an empty queue is read before it counts as drained.
	idle = 500 * time.Millisecond
)

func main() {
	scenario := flag.String("scenario", "order", "order or missing")
	count := flag.Int("count", 5000, "messages of one run")
	rate := flag.Int("rate", 1000, "messages per second of the paced runs")
	limit := flag.Int("limit", 1000, "messages in flight in the order scenario")
	if err := cli.Parse(); err != nil {
		log.Fatal(err)
	}
	if *count <= 0 || *rate <= 0 || *limit <= 0 {
		log.Fatal("-count, -rate and -limit must be positive")
	}

	conn, err := rmqlab.Dial()
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()

	switch *scenario {
	case "order":
		err = runOrder(conn, *count, *rate, *limit)
	case "missing":
		err = runMissing(conn, *count, *rate)
	default:
		err = fmt.Errorf("-scenario must be order or missing, got %q", *scenario)
	}
	if err != nil {
		log.Fatal(err)
	}
}

// copier publishes messages in the background. Send never waits and reports
// whether the message was accepted. Close waits for the accepted ones.
type copier interface {
	Send(seq int) bool
	Close()
}

func runOrder(conn *amqp.Connection, count, rate, limit int) error {
	for _, load := range []struct {
		name string
		rate int
	}{{"burst", 0}, {"paced", rate}} {
		for _, name := range []string{"pool", "queue"} {
			if err := measureOrder(conn, name, load.name, count, load.rate, limit); err != nil {
				return fmt.Errorf("%s %s: %w", name, load.name, err)
			}
		}
	}
	return nil
}

func measureOrder(conn *amqp.Connection, name, load string, count, rate, limit int) error {
	ch, err := setUp(conn, false)
	if err != nil {
		return err
	}
	defer ch.Close()

	var failed atomic.Uint64
	publish := func(seq int) {
		if err := publishTo(ch, commonExchange, seq); err != nil {
			failed.Add(1)
		}
	}
	var c copier
	if name == "pool" {
		c = newPool(limit, publish)
	} else {
		c = newSequential(limit, publish)
	}
	dropped := 0
	pace(count, rate, func(seq int) {
		if !c.Send(seq) {
			dropped++
		}
	})
	c.Close()
	if n := failed.Load(); n > 0 {
		return fmt.Errorf("%d publishes failed", n)
	}

	got, err := drain(conn)
	if err != nil {
		return err
	}
	fmt.Printf("copier=%-5s load=%s sent=%d dropped=%d received=%d out_of_order=%d\n",
		name, load, count, dropped, len(got), outOfOrder(got))
	return nil
}

// pool runs every message on a goroutine of its own.
type pool struct {
	room    chan struct{}
	running sync.WaitGroup
	publish func(seq int)
}

func newPool(limit int, publish func(int)) *pool {
	return &pool{room: make(chan struct{}, limit), publish: publish}
}

func (p *pool) Send(seq int) bool {
	select {
	case p.room <- struct{}{}:
	default:
		return false
	}
	p.running.Go(func() {
		p.publish(seq)
		<-p.room
	})
	return true
}

func (p *pool) Close() { p.running.Wait() }

// sequential publishes from a channel on one goroutine.
type sequential struct {
	queued chan int
	done   chan struct{}
}

func newSequential(limit int, publish func(int)) *sequential {
	s := &sequential{queued: make(chan int, limit), done: make(chan struct{})}
	go func() {
		defer close(s.done)
		for seq := range s.queued {
			publish(seq)
		}
	}()
	return s
}

func (s *sequential) Send(seq int) bool {
	select {
	case s.queued <- seq:
		return true
	default:
		return false
	}
}

func (s *sequential) Close() {
	close(s.queued)
	<-s.done
}

func runMissing(conn *amqp.Connection, count, rate int) error {
	for _, declared := range []bool{false, true} {
		if err := measureMissing(conn, count, rate, declared); err != nil {
			return fmt.Errorf("rare_exchange_declared=%t: %w", declared, err)
		}
	}
	return nil
}

// measureMissing publishes one stream on one channel. It opens a new channel
// when a publish fails and sends that message again.
func measureMissing(conn *amqp.Connection, count, rate int, declared bool) error {
	ch, err := setUp(conn, declared)
	if err != nil {
		return err
	}
	common, reopened := 0, 0
	var failure error
	pace(count, rate, func(seq int) {
		if failure != nil {
			return
		}
		exchange := commonExchange
		if seq%rareEvery == 0 {
			exchange = rareExchange
		} else {
			common++
		}
		err := publishTo(ch, exchange, seq)
		if errors.Is(err, amqp.ErrClosed) {
			reopened++
			if ch, err = conn.Channel(); err == nil {
				err = publishTo(ch, exchange, seq)
			}
		}
		failure = err
	})
	if failure != nil {
		return failure
	}
	// The last message is for the rare exchange when count is a multiple of
	// rareEvery. The 404 for it closes the channel before or during Close.
	if err := ch.Close(); err != nil && !errors.Is(err, amqp.ErrClosed) && !isNotFound(err) {
		return err
	}

	got, err := drain(conn)
	if err != nil {
		return err
	}
	fmt.Printf("rare_exchange_declared=%-5t common_sent=%d common_received=%d common_lost=%d channels_reopened=%d\n",
		declared, common, len(got), common-len(got), reopened)
	return nil
}

func isNotFound(err error) bool {
	var answer *amqp.Error
	return errors.As(err, &answer) && answer.Code == amqp.NotFound
}

// setUp declares the exchanges and an empty queue for the common one. It
// deletes the rare exchange unless withRare is set.
func setUp(conn *amqp.Connection, withRare bool) (*amqp.Channel, error) {
	ch, err := conn.Channel()
	if err != nil {
		return nil, err
	}
	if _, err := ch.QueueDelete(queue, false, false, false); err != nil {
		return nil, err
	}
	if err := ch.ExchangeDelete(rareExchange, false, false); err != nil {
		return nil, err
	}
	if err := ch.ExchangeDeclare(commonExchange, "topic", true, false, false, false, nil); err != nil {
		return nil, err
	}
	if withRare {
		if err := ch.ExchangeDeclare(rareExchange, "topic", true, false, false, false, nil); err != nil {
			return nil, err
		}
	}
	if _, err := ch.QueueDeclare(queue, true, false, false, false, nil); err != nil {
		return nil, err
	}
	if err := ch.QueueBind(queue, "#", commonExchange, false, nil); err != nil {
		return nil, err
	}
	return ch, nil
}

func publishTo(ch *amqp.Channel, exchange string, seq int) error {
	return ch.PublishWithContext(context.Background(), exchange, "lab", false, false, amqp.Publishing{Body: []byte(strconv.Itoa(seq))})
}

// pace calls send with the numbers from 1 to count, rate times per second. A
// rate of 0 does not wait.
func pace(count, rate int, send func(seq int)) {
	start := time.Now()
	for seq := 1; seq <= count; seq++ {
		if rate > 0 {
			time.Sleep(time.Until(start.Add(time.Duration(seq-1) * time.Second / time.Duration(rate))))
		}
		send(seq)
	}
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
	timer := time.NewTimer(idle)
	defer timer.Stop()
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
			timer.Reset(idle)
		case <-timer.C:
			return got, nil
		}
	}
}

// outOfOrder counts the numbers that come after a higher one.
func outOfOrder(seqs []int) int {
	late, highest := 0, 0
	for _, seq := range seqs {
		if seq < highest {
			late++
		}
		highest = max(highest, seq)
	}
	return late
}
