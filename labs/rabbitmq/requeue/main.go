// Command requeue shows where a message goes when a consumer gives it back.
// The queue holds the messages 1 to 6. The lab takes 1, 2 and 3 with basic.get,
// gives them back and reads the queue until it is empty.
//
// The messages go back with a nack in the order 1 2 3, with a nack in the
// order 3 2 1, or all at once when the channel closes. The reversed nack tells
// two rules apart that look the same otherwise. A queue that uses the old
// places reads 1 2 3 again, and one that keeps the order of the returns reads
// 3 2 1.
//
// Run from the repository root with the local stack up (make up):
//
//	go run ./labs/rabbitmq/requeue
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"slices"
	"strconv"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/chaugiakhang193/go-mini-feed/internal/cli"
	"github.com/chaugiakhang193/go-mini-feed/labs/rabbitmq/internal/rmqlab"
)

const (
	total = 6
	taken = 3
)

func main() {
	if err := cli.Parse(); err != nil {
		log.Fatal(err)
	}

	conn, err := rmqlab.Dial()
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()

	for _, queueType := range []string{amqp.QueueTypeClassic, amqp.QueueTypeQuorum} {
		for _, giveBack := range []string{"nack", "nack-reversed", "close"} {
			if err := measure(conn, queueType, giveBack); err != nil {
				log.Fatalf("%s %s: %v", queueType, giveBack, err)
			}
		}
	}
}

// measure runs one combination on a new queue and prints one line.
func measure(conn *amqp.Connection, queueType, giveBack string) error {
	queue := "lab_requeue_" + queueType
	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	defer ch.Close()
	if _, err := ch.QueueDelete(queue, false, false, false); err != nil {
		return err
	}
	if _, err := ch.QueueDeclare(queue, true, false, false, false, amqp.Table{amqp.QueueTypeArg: queueType}); err != nil {
		return err
	}
	if err := fill(ch, queue); err != nil {
		return err
	}

	holder, err := conn.Channel()
	if err != nil {
		return err
	}
	held, err := get(holder, queue, taken)
	if err != nil {
		return err
	}
	if giveBack == "nack-reversed" {
		slices.Reverse(held)
	}
	if giveBack != "close" {
		for _, d := range held {
			if err := d.Nack(false, true); err != nil {
				return err
			}
		}
	}
	// The close hands back whatever the channel still holds.
	if err := holder.Close(); err != nil {
		return err
	}
	if _, err := rmqlab.WaitDepth(ch, queue, total, 5*time.Second); err != nil {
		return err
	}

	again, err := get(ch, queue, total)
	if err != nil {
		return err
	}
	order, err := numbers(again)
	if err != nil {
		return err
	}
	fmt.Printf("queue=%-7s give_back=%-13s read_again=%v\n", queueType, giveBack, order)
	return again[len(again)-1].Ack(true)
}

// fill publishes the numbers from 1 to total and waits for the confirms.
func fill(ch *amqp.Channel, queue string) error {
	if err := ch.Confirm(false); err != nil {
		return err
	}
	for i := 1; i <= total; i++ {
		msg := amqp.Publishing{DeliveryMode: amqp.Persistent, Body: []byte(strconv.Itoa(i))}
		confirm, err := ch.PublishWithDeferredConfirmWithContext(context.Background(), "", queue, false, false, msg)
		if err != nil {
			return err
		}
		if !confirm.Wait() {
			return fmt.Errorf("message %d was not confirmed", i)
		}
	}
	return nil
}

// get takes n messages and leaves them unacknowledged.
func get(ch *amqp.Channel, queue string, n int) ([]amqp.Delivery, error) {
	deliveries := make([]amqp.Delivery, 0, n)
	for range n {
		d, ok, err := ch.Get(queue, false)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, errors.New("the queue is empty too early")
		}
		deliveries = append(deliveries, d)
	}
	return deliveries, nil
}

func numbers(deliveries []amqp.Delivery) ([]int, error) {
	order := make([]int, 0, len(deliveries))
	for _, d := range deliveries {
		n, err := strconv.Atoi(string(d.Body))
		if err != nil {
			return nil, err
		}
		order = append(order, n)
	}
	return order, nil
}
