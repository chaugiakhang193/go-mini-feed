package rabbitmq

import (
	"context"
	"errors"
	"fmt"
	"log"

	amqp "github.com/rabbitmq/amqp091-go"
)

// maxUnconfirmed is the number of messages a Client sends ahead of their
// confirms. It bounds what a reconnection has to send again.
const maxUnconfirmed = 500

// errNacked is a message the broker took from the socket and could not store.
var errNacked = errors.New("the broker could not store a message")

// receipts are the notifications of a session in confirm mode. The library
// sends to them from the goroutine that reads the socket. Each channel has
// room for maxUnconfirmed values, and that goroutine never waits.
type receipts struct {
	confirms <-chan amqp.Confirmation
	returns  <-chan amqp.Return
	// down gets the reason when the broker closes the channel.
	down <-chan *amqp.Error
}

// confirmMode switches ch to publisher confirms.
func confirmMode(ch *amqp.Channel) (receipts, error) {
	if err := ch.Confirm(false); err != nil {
		return receipts{}, fmt.Errorf("enable confirms: %w", err)
	}
	return receipts{
		confirms: ch.NotifyPublish(make(chan amqp.Confirmation, maxUnconfirmed)),
		returns:  ch.NotifyReturn(make(chan amqp.Return, maxUnconfirmed)),
		down:     ch.NotifyClose(make(chan *amqp.Error, 1)),
	}, nil
}

// Sync waits until the broker has confirmed every message sent so far. A
// message to a durable queue is then on disk. Without Config.Confirm, Sync
// returns nil immediately after checking for a closed client or an ended context.
//
// When the session ends first, Sync connects again the way Publish does and
// sends every unconfirmed message again, in order. The broker may have stored
// some of them before, and those arrive twice. Sync also opens a lost
// connection again when nothing is unconfirmed.
//
// Sync returns the error of ctx when ctx ends first. The messages stay
// unconfirmed and the next call takes care of them. It gives them up and
// returns an error when the broker closes the session over one of them twice.
// An exchange that does not exist does that.
func (c *Client) Sync(ctx context.Context) error {
	if c.closed {
		return amqp.ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if !c.confirm {
		return nil
	}
	defer c.watch(ctx)()
	refusals := 0
	for {
		if c.sess != nil {
			err := c.awaitConfirms(ctx)
			if err == nil {
				return nil
			}
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return err
			}
			// A NACK leaves its message at the head of unconfirmed. The next
			// confirm on this session belongs to a different message.
			log.Printf("WARN op=confirm_failed unconfirmed=%d vhost=%s err=%v", len(c.unconfirmed), c.vhost, err)
			c.dropSession()
			if err := ctx.Err(); err != nil {
				return err
			}
			if refused(err) {
				refusals++
			}
			if refusals == 2 {
				lost := len(c.unconfirmed)
				c.unconfirmed = nil
				return fmt.Errorf("give up %d unconfirmed messages: %w", lost, err)
			}
		}
		if err := c.reconnect(ctx); err != nil {
			return err
		}
	}
}

// awaitConfirms reads the confirms of the session until no message is
// unconfirmed. The library puts them into the order of the publishes.
func (c *Client) awaitConfirms(ctx context.Context) error {
	for len(c.unconfirmed) > 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case confirm, ok := <-c.sess.confirms:
			if !ok {
				return c.sess.reason()
			}
			c.countReturns(c.sess)
			if !confirm.Ack {
				return errNacked
			}
			c.unconfirmed = c.unconfirmed[1:]
		}
	}
	c.unconfirmed = nil
	if c.sess.lost() {
		return c.sess.reason()
	}
	return nil
}

// countReturns counts the messages no queue is bound for. The broker returns
// such a message before it confirms it.
func (c *Client) countReturns(s *session) {
	for {
		select {
		case r, ok := <-s.returns:
			if !ok {
				return
			}
			if c.returned.Add(1) == 1 {
				log.Printf("WARN op=message_unroutable exchange=%s routing_key=%s effect=dropped by the broker reason=%s",
					r.Exchange, r.RoutingKey, r.ReplyText)
			}
		default:
			return
		}
	}
}

// Returned is the number of messages the broker dropped because no queue is
// bound for them. It counts with Config.Mandatory only. It may be called from
// any goroutine.
func (c *Client) Returned() uint64 { return c.returned.Load() }

// lost reports whether the channel or its connection has closed.
func (s *session) lost() bool { return s.isClosed != nil && s.isClosed() }

// reason says why the session ended.
func (s *session) reason() error {
	select {
	case err := <-s.down:
		if err != nil {
			return err
		}
	default:
	}
	return amqp.ErrClosed
}

// Health returns nil while the client has a connection that takes messages.
// It may be called from any goroutine.
func (c *Client) Health() error {
	s := c.live.Load()
	switch {
	case s == nil || s.lost():
		return errors.New("no connection to the broker")
	case s.blocked.Load():
		return errors.New("the broker blocks publishers")
	default:
		return nil
	}
}

// watchBlocked logs when the broker stops reading from the connection and when
// it goes on. RabbitMQ does that to every publisher while it is short of
// memory or disk space. A publish still returns nil then, as long as the
// socket has room. It returns when the connection has ended.
func (s *session) watchBlocked(vhost string, changes <-chan amqp.Blocking) {
	for change := range changes {
		s.blocked.Store(change.Active)
		if change.Active {
			log.Printf("WARN op=broker_blocked vhost=%s reason=%s", vhost, change.Reason)
		} else {
			log.Printf("op=broker_unblocked vhost=%s", vhost)
		}
	}
}
