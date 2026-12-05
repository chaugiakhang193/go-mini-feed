// Package broker is the part of a message broker that the feed binaries use.
// They need only three operations from it. They declare an exchange, publish
// to it and close. The gateway does not know whether the implementation behind
// Broker is a single RabbitMQ connection or a wrapper over several brokers.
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
// handed to the broker connection. It does not promise that a queue holds it.
type Broker interface {
	// DeclareExchange creates a durable topic exchange, or checks that one
	// with the same name and type exists.
	DeclareExchange(ctx context.Context, name string) error
	// Publish sends e. Body is only read. An implementation may keep Body
	// after Publish returns, and the caller must not change it afterwards.
	Publish(ctx context.Context, e Envelope) error
	// Close releases the connection. It is safe to call more than once.
	Close() error
}
