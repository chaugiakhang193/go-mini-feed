// Command resubscribe compares two consumers that dial again after their
// connection is cut.
//
// A subscription belongs to the channel it was made on and ends with it. The
// first consumer opens a new connection and a new channel, and leaves out
// Consume. The second one also calls Consume. Both end up connected with an
// open channel. The lab publishes -n messages before the cut and -n after the
// reconnect, and prints how many of them each consumer received, how many
// consumers the queue has and how many messages wait in it.
//
// The consumers dial through a TCP proxy in this process, which cuts them off
// for -outage without a restart of the broker. The publisher has a direct
// connection.
//
// amqp091-go v1.15.0 restores subscriptions by itself only when
// Config.Recovery is set. amqp.Dial leaves it unset.
//
// Run from the repository root with the local stack up (make up):
//
//	go run ./labs/rabbitmq/resubscribe
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"strconv"
	"sync/atomic"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/chaugiakhang193/go-mini-feed/internal/cli"
	"github.com/chaugiakhang193/go-mini-feed/labs/rabbitmq/internal/rmqlab"
)

const (
	queue = "lab_resubscribe"

	// redialPause is the time between two dials during the outage.
	redialPause = 100 * time.Millisecond

	// window is how long the lab watches the consumer after the messages
	// behind the reconnect are published.
	window = time.Second

	// limit ends a step that does not finish.
	limit = 10 * time.Second
)

func main() {
	count := flag.Int("n", 100, "messages before the cut and again after it")
	outage := flag.Duration("outage", time.Second, "how long the consumer is cut off")
	if err := cli.Parse(); err != nil {
		log.Fatal(err)
	}
	if *count <= 0 {
		log.Fatal("-n must be positive")
	}

	conn, err := rmqlab.Dial()
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()
	for _, consumeAgain := range []bool{false, true} {
		if err := measure(conn, *count, *outage, consumeAgain); err != nil {
			log.Fatalf("consume_again=%t: %v", consumeAgain, err)
		}
	}
}

func measure(direct *amqp.Connection, count int, outage time.Duration, consumeAgain bool) error {
	ch, err := direct.Channel()
	if err != nil {
		return err
	}
	defer ch.Close()
	if err := setUp(ch); err != nil {
		return err
	}

	proxy, dial, err := rmqlab.ProxyBroker()
	if err != nil {
		return err
	}
	defer proxy.Close()
	c := &consumer{dial: dial}
	if err := c.connect(true); err != nil {
		return err
	}
	defer func() { c.conn.Close() }()
	lost := c.conn.NotifyClose(make(chan *amqp.Error, 1))

	if err := publish(ch, count); err != nil {
		return err
	}
	if err := c.waitReceived(count); err != nil {
		return err
	}

	proxy.SetDown(true)
	<-lost
	backUp := time.AfterFunc(outage, func() { proxy.SetDown(false) })
	defer backUp.Stop()
	if err := c.reconnect(consumeAgain, outage+limit); err != nil {
		return err
	}

	if err := publish(ch, count); err != nil {
		return err
	}
	time.Sleep(window)
	state, err := ch.QueueDeclarePassive(queue, true, false, false, false, nil)
	if err != nil {
		return err
	}
	fmt.Printf("consume_again=%-5t connected=%t channel_open=%t queue_consumers=%d received_before=%d received_after=%d queue_depth=%d\n",
		consumeAgain, !c.conn.IsClosed(), !c.ch.IsClosed(), state.Consumers, count, int(c.received.Load())-count, state.Messages)
	return nil
}

// consumer counts the messages of the queue.
type consumer struct {
	dial     func() (*amqp.Connection, error)
	conn     *amqp.Connection
	ch       *amqp.Channel
	received atomic.Int64
}

// connect opens a connection and a channel, and subscribes when subscribe is
// set.
func (c *consumer) connect(subscribe bool) error {
	conn, err := c.dial()
	if err != nil {
		return err
	}
	ch, err := conn.Channel()
	if err != nil {
		conn.Close()
		return err
	}
	if subscribe {
		// With automatic acknowledgements the broker forgets a message once it
		// is sent. The cut cannot bring back one that is already counted.
		deliveries, err := ch.Consume(queue, "", true, false, false, false, nil)
		if err != nil {
			conn.Close()
			return err
		}
		go c.count(deliveries)
	}
	c.conn, c.ch = conn, ch
	return nil
}

// count returns when the channel of the deliveries closes.
func (c *consumer) count(deliveries <-chan amqp.Delivery) {
	for range deliveries {
		c.received.Add(1)
	}
}

// reconnect dials until it succeeds or timeout has passed.
func (c *consumer) reconnect(subscribe bool, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		err := c.connect(subscribe)
		if err == nil {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("no connection after %s: %w", timeout, err)
		}
		time.Sleep(redialPause)
	}
}

func (c *consumer) waitReceived(want int) error {
	deadline := time.Now().Add(limit)
	for int(c.received.Load()) < want {
		if time.Now().After(deadline) {
			return fmt.Errorf("received %d messages after %s, want %d", c.received.Load(), limit, want)
		}
		time.Sleep(10 * time.Millisecond)
	}
	return nil
}

// setUp declares an empty queue and puts ch in confirm mode.
func setUp(ch *amqp.Channel) error {
	if _, err := ch.QueueDelete(queue, false, false, false); err != nil {
		return err
	}
	if _, err := ch.QueueDeclare(queue, true, false, false, false, nil); err != nil {
		return err
	}
	return ch.Confirm(false)
}

// publish returns when the broker has confirmed all messages.
func publish(ch *amqp.Channel, count int) error {
	ctx, cancel := context.WithTimeout(context.Background(), limit)
	defer cancel()
	confirms := make([]*amqp.DeferredConfirmation, 0, count)
	for i := range count {
		confirm, err := ch.PublishWithDeferredConfirmWithContext(ctx, "", queue, false, false, amqp.Publishing{Body: []byte(strconv.Itoa(i))})
		if err != nil {
			return err
		}
		confirms = append(confirms, confirm)
	}
	for _, confirm := range confirms {
		acked, err := confirm.WaitContext(ctx)
		if err != nil {
			return err
		}
		if !acked {
			return errors.New("the broker refused a message")
		}
	}
	return nil
}
