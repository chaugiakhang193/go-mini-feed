// Command poison measures what messages that can never be handled do to the
// messages behind them. The queue holds -poison broken messages followed by
// -good ones. The consumer answers a broken message with a requeue in the
// first run and with a reject in the second. The queue has a dead letter
// exchange.
//
// Run from the repository root with the local stack up (make up):
//
//	go run ./labs/rabbitmq/poison
//	go run ./labs/rabbitmq/poison -poison 1
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/chaugiakhang193/go-mini-feed/internal/cli"
	"github.com/chaugiakhang193/go-mini-feed/labs/rabbitmq/internal/rmqlab"
)

const (
	workQueue    = "lab_poison_work"
	deadExchange = "lab_poison_dead"
	deadQueue    = "lab_poison_dead"

	broken = "broken"
	good   = "good"
)

func main() {
	poison := flag.Int("poison", 10, "broken messages at the front of the queue")
	goodCount := flag.Int("good", 1000, "messages behind them")
	prefetch := flag.Int("prefetch", 10, "unacknowledged messages the consumer may hold, 0 for no limit")
	limit := flag.Duration("for", 3*time.Second, "longest time of one run")
	if err := cli.Parse(); err != nil {
		log.Fatal(err)
	}
	if *prefetch < 0 || *prefetch > rmqlab.MaxPrefetch {
		log.Fatalf("-prefetch must be 0 to %d, got %d", rmqlab.MaxPrefetch, *prefetch)
	}

	conn, err := rmqlab.Dial()
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()

	for _, answer := range []string{"requeue", "reject"} {
		if err := measure(conn, answer, *poison, *goodCount, *prefetch, *limit); err != nil {
			log.Fatalf("%s: %v", answer, err)
		}
	}
}

// measure fills a new queue, consumes it until every good message is done or
// limit has passed, and prints one line.
func measure(conn *amqp.Connection, answer string, poison, goodCount, prefetch int, limit time.Duration) error {
	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	defer ch.Close()
	if err := setUp(ch); err != nil {
		return err
	}
	if err := fill(ch, poison, goodCount); err != nil {
		return err
	}

	if err := ch.Qos(prefetch, 0, false); err != nil {
		return err
	}
	deliveries, err := ch.Consume(workQueue, "", false, false, false, false, nil)
	if err != nil {
		return err
	}
	timeout := time.After(limit)
	start := time.Now()
	brokenSeen, goodDone := 0, 0
	for running := true; running && goodDone < goodCount; {
		select {
		case <-timeout:
			running = false
		case d, ok := <-deliveries:
			if !ok {
				return fmt.Errorf("the broker closed the channel")
			}
			if string(d.Body) == broken {
				brokenSeen++
				err = d.Reject(answer == "requeue")
			} else {
				goodDone++
				err = d.Ack(false)
			}
			if err != nil {
				return err
			}
		}
	}
	elapsed := time.Since(start)
	dead := 0
	if answer == "reject" {
		if dead, err = rmqlab.WaitDepth(ch, deadQueue, poison, 2*time.Second); err != nil {
			return err
		}
	}
	fmt.Printf("answer=%-7s poison=%d good=%d prefetch=%d ran=%s good_done=%d broken_deliveries=%d dead_lettered=%d\n",
		answer, poison, goodCount, prefetch, elapsed.Round(time.Millisecond), goodDone, brokenSeen, dead)
	return nil
}

// setUp declares the queues again, empty.
func setUp(ch *amqp.Channel) error {
	for _, queue := range []string{workQueue, deadQueue} {
		if _, err := ch.QueueDelete(queue, false, false, false); err != nil {
			return err
		}
	}
	if err := ch.ExchangeDeclare(deadExchange, "fanout", true, false, false, false, nil); err != nil {
		return err
	}
	if _, err := ch.QueueDeclare(workQueue, true, false, false, false, amqp.Table{"x-dead-letter-exchange": deadExchange}); err != nil {
		return err
	}
	if _, err := ch.QueueDeclare(deadQueue, true, false, false, false, nil); err != nil {
		return err
	}
	return ch.QueueBind(deadQueue, "", deadExchange, false, nil)
}

// fill publishes the broken messages and then the good ones through the
// default exchange, and waits until the queue holds them all.
func fill(ch *amqp.Channel, poison, goodCount int) error {
	for i := range poison + goodCount {
		body := good
		if i < poison {
			body = broken
		}
		msg := amqp.Publishing{ContentType: "text/plain", Body: []byte(body)}
		if err := ch.PublishWithContext(context.Background(), "", workQueue, false, false, msg); err != nil {
			return err
		}
	}
	_, err := rmqlab.WaitDepth(ch, workQueue, poison+goodCount, 5*time.Second)
	return err
}
