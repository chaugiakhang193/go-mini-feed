package rabbitmq

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/chaugiakhang193/go-mini-feed/internal/broker"
)

// errCancelled is what a Consumer reports when the broker ends the
// subscription but keeps the channel open. RabbitMQ does that when the queue
// is deleted.
var errCancelled = errors.New("the broker cancelled the consumer")

// Queue is the input of a Consumer.
type Queue struct {
	// Name is the queue. It is declared durable when it does not exist.
	Name string
	// Exchange is the topic exchange the queue is bound to. It is declared
	// the way Client.DeclareExchange does it. The consumer may start before
	// the publisher.
	Exchange string
	// BindingKey is the topic pattern of the binding. "#" matches every
	// routing key.
	BindingKey string
	// Prefetch is the number of messages the broker sends ahead of their
	// acknowledgements.
	Prefetch int
}

// inbox is the part of *amqp.Channel that a running Consumer uses. Tests
// replace it.
type inbox interface {
	Consume(queue, consumer string, autoAck, exclusive, noLocal, noWait bool, args amqp.Table) (<-chan amqp.Delivery, error)
	Cancel(consumer string, noWait bool) error
}

// Consumer receives the messages of one queue on a connection of its own. A
// broker that slows down a connection that publishes too fast would hold up
// the acknowledgements on it as well.
type Consumer struct {
	link
	name  string
	queue Queue
	conn  io.Closer
	ch    inbox
	// down gets the reason when the broker or the network closes the channel.
	down     chan *amqp.Error
	isClosed func() bool
}

// DialConsumer connects once, declares q and its exchange, binds them and sets
// the prefetch. Messages start to arrive with Run. The error names the host,
// port and vhost and never contains the password. DialConsumer returns the
// error of ctx when ctx ends first.
func DialConsumer(ctx context.Context, cfg Config, q Queue) (*Consumer, error) {
	return dialConsumerWith(ctx, cfg, q, nil)
}

// RedialConsumer connects again after a Consumer was lost. It waits between the
// attempts the way Publish does, until one works, ctx ends or the broker
// refuses the connection or the declarations.
//
// A Consumer never subscribes again on its own. The connection of a library
// can come back without the subscription, and the process would look alive and
// receive nothing.
func RedialConsumer(ctx context.Context, cfg Config, q Queue) (*Consumer, error) {
	return retry(ctx, sleep, "op=consumer_reconnected", cfg.VHost, func(ctx context.Context) (*Consumer, error) {
		return DialConsumer(ctx, cfg, q)
	})
}

// dialConsumerWith is DialConsumer with the function that opens the TCP
// connection, nil for the default.
func dialConsumerWith(ctx context.Context, cfg Config, q Queue, netDial func(network, addr string) (net.Conn, error)) (*Consumer, error) {
	uri, err := buildURL(cfg)
	if err != nil {
		return nil, err
	}
	c := &Consumer{name: cfg.Name, queue: q}
	defer c.watch(ctx)()
	conn, ch, err := open(ctx, cfg, uri, c.track(ctx, netDial))
	if err != nil {
		return nil, err
	}
	if err := prepare(ch, q); err != nil {
		conn.Close()
		if ctx.Err() != nil {
			err = ctx.Err()
		}
		return nil, fmt.Errorf("queue %s: %w", q.Name, err)
	}
	c.conn, c.ch, c.isClosed = conn, ch, conn.IsClosed
	c.down = ch.NotifyClose(make(chan *amqp.Error, 1))
	return c, nil
}

// prepare declares the exchange and the queue, binds them and limits the
// unacknowledged messages of the channel.
func prepare(ch *amqp.Channel, q Queue) error {
	if err := declareTopic(ch, q.Exchange); err != nil {
		return fmt.Errorf("declare exchange %s: %w", q.Exchange, err)
	}
	if _, err := ch.QueueDeclare(q.Name, true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare: %w", err)
	}
	if err := ch.QueueBind(q.Name, q.BindingKey, q.Exchange, false, nil); err != nil {
		return fmt.Errorf("bind to %s: %w", q.Exchange, err)
	}
	if err := ch.Qos(q.Prefetch, 0, false); err != nil {
		return fmt.Errorf("set prefetch %d: %w", q.Prefetch, err)
	}
	return nil
}

// Run calls deliver for every message, in the order the broker sends them, on
// the calling goroutine. A deliver that waits holds up the messages behind it.
// The messages may be settled later and on other goroutines, until Close.
//
// Run returns nil when ctx ends. The broker sends no more messages then. The
// channel stays open for the messages that deliver already has. Run returns an
// error when the subscription ends any other way. Every message without an
// answer is then delivered again to the next consumer of the queue, and
// settling it here fails.
func (c *Consumer) Run(ctx context.Context, deliver func(broker.Message)) error {
	deliveries, err := c.ch.Consume(c.queue.Name, c.name, false, false, false, false, nil)
	if err != nil {
		return fmt.Errorf("consume %s: %w", c.queue.Name, err)
	}
	for {
		// A select with both cases ready picks one at random. The check keeps
		// a busy queue from delaying the stop.
		if ctx.Err() != nil {
			return c.unsubscribe()
		}
		select {
		case <-ctx.Done():
		case d, ok := <-deliveries:
			if !ok {
				return fmt.Errorf("consume %s: %w", c.queue.Name, c.reason())
			}
			deliver(broker.Message{Body: d.Body, Redelivered: d.Redelivered, Settler: delivery{d}})
		}
	}
}

// unsubscribe tells the broker to send no more messages. A broker that does
// not answer within closeTimeout has its connection closed.
func (c *Consumer) unsubscribe() error {
	timer := time.AfterFunc(closeTimeout, c.abort)
	defer timer.Stop()
	if err := c.ch.Cancel(c.name, false); err != nil && !errors.Is(err, amqp.ErrClosed) {
		return fmt.Errorf("unsubscribe from %s: %w", c.queue.Name, err)
	}
	return nil
}

// reason says why the library closed the delivery channel. It puts the error
// into down before it closes the deliveries.
func (c *Consumer) reason() error {
	select {
	case err, ok := <-c.down:
		if ok && err != nil {
			return err
		}
		return amqp.ErrClosed
	default:
		return errCancelled
	}
}

// Health returns nil while the consumer has its connection. It may be called
// from any goroutine.
func (c *Consumer) Health() error {
	if c.isClosed != nil && c.isClosed() {
		return errors.New("no connection to the broker")
	}
	return nil
}

// Close closes the connection. The broker puts every message without an
// answer back at its place in the queue. Close waits for the broker the way
// Client.Close does.
func (c *Consumer) Close() error {
	return c.closeConn(c.conn)
}

// delivery settles one message on the channel it arrived on. In amqp091-go
// v1.15.0 Ack, Nack and Reject hold the lock of the channel while they send,
// and any goroutine may call them.
type delivery struct {
	d amqp.Delivery
}

func (s delivery) Ack() error     { return s.d.Ack(false) }
func (s delivery) Requeue() error { return s.d.Nack(false, true) }
func (s delivery) Reject() error  { return s.d.Reject(false) }
