// Package broker is the part of a message broker that the feed binaries use.
// Broker is the publishing side. The gateway does not know whether the
// implementation behind it is a single RabbitMQ connection or a wrapper over
// several brokers. Message is what a consumer receives.
package broker

import "context"

// Envelope is one message with the address it is published to. The names
// follow AMQP. The exchange receives the message. The routing key decides
// which bound queues get a copy.
type Envelope struct {
	Exchange   string
	RoutingKey string
	Body       []byte
}

// Broker publishes envelopes. Publish returns nil once the message has been
// handed to the broker connection. Sync says whether the broker has it.
type Broker interface {
	// DeclareExchange creates a durable topic exchange, or checks that one
	// with the same name and type exists.
	DeclareExchange(ctx context.Context, name string) error
	// Publish sends e. Body is only read. An implementation may keep Body
	// after Publish returns, and the caller must not change it afterwards.
	Publish(ctx context.Context, e Envelope) error
	// Sync waits until the broker is responsible for every message published
	// before. One Sync after many publishes costs one round trip. An
	// implementation that does not ask its broker for confirms returns nil at
	// once.
	Sync(ctx context.Context) error
	// Close releases the connection. It is safe to call more than once.
	Close() error
}

// Settler answers the broker about one received message. Exactly one of its
// methods has to be called, once. A message without an answer stays reserved
// for the consumer, and the broker delivers it again when the connection of
// the consumer closes.
type Settler interface {
	// Ack says the message is done. The broker deletes it.
	Ack() error
	// Requeue gives the message back to be delivered again. Messages that
	// followed it may be delivered before it.
	Requeue() error
	// Reject says the message can never be handled. The broker drops it, or
	// dead-letters it when the queue has a dead letter exchange.
	Reject() error
}

// Message is one message received from a queue.
type Message struct {
	Body []byte
	// Redelivered reports that the broker delivered the message before. The
	// earlier attempt may have been handled up to its Ack.
	Redelivered bool
	Settler
}
