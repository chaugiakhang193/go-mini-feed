// Package rmqlab has the helpers the RabbitMQ labs share: connecting to the
// broker and reading how many messages a queue holds.
package rmqlab

import (
	"fmt"
	"log"
	"net"
	"net/url"
	"strconv"
	"time"

	"github.com/joho/godotenv"
	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/chaugiakhang193/go-mini-feed/internal/config"
)

// Vhost is the virtual host every lab runs in.
const Vhost = "/lab"

// MaxPrefetch is the largest prefetch count of basic.qos, a 16-bit field in
// AMQP 0-9-1. amqp091-go v1.15.0 sends the lower 16 bits of a larger one.
const MaxPrefetch = 65535

// Dial opens a connection to Vhost with DialVhost.
func Dial() (*amqp.Connection, error) {
	return DialVhost(Vhost)
}

// DialVhost loads .env when present, reads the RabbitMQ settings from the
// environment and opens a connection to vhost.
func DialVhost(vhost string) (*amqp.Connection, error) {
	env, err := loadEnv()
	if err != nil {
		return nil, err
	}
	return dial(env, env.RabbitMQHost, env.RabbitMQPort, vhost)
}

// ProxyBroker starts a Proxy in front of the broker of the environment. The
// function it returns opens a connection to Vhost through the proxy.
func ProxyBroker() (*Proxy, func() (*amqp.Connection, error), error) {
	env, err := loadEnv()
	if err != nil {
		return nil, nil, err
	}
	p, err := NewProxy(net.JoinHostPort(env.RabbitMQHost, strconv.Itoa(env.RabbitMQPort)))
	if err != nil {
		return nil, nil, err
	}
	addr := p.listener.Addr().(*net.TCPAddr)
	connect := func() (*amqp.Connection, error) {
		return dial(env, addr.IP.String(), addr.Port, Vhost)
	}
	return p, connect, nil
}

func loadEnv() (*config.Env, error) {
	if err := godotenv.Load(); err != nil {
		log.Printf("no .env file, using the process environment: %v", err)
	}
	return config.LoadEnv()
}

// dial opens a connection to vhost with the user and password of env.
func dial(env *config.Env, host string, port int, vhost string) (*amqp.Connection, error) {
	uri, err := buildURL(host, port, env.RabbitMQUser, env.RabbitMQPassword, vhost)
	if err != nil {
		return nil, err
	}
	conn, err := amqp.Dial(uri)
	if err != nil {
		return nil, fmt.Errorf("dial %s:%d: %w", host, port, err)
	}
	return conn, nil
}

// buildURL returns the AMQP URL for vhost.
//
// The leading slash belongs to the vhost name and has to be escaped.
// "amqp://host/lab" is vhost "lab"; "amqp://host/%2Flab" is vhost "/lab".
//
// A parse error from net/url quotes the whole URL, password included.
// buildURL parses the URL before amqp.Dial gets it and reports a bad one by
// host and port only.
func buildURL(host string, port int, user, password, vhost string) (string, error) {
	userinfo := url.UserPassword(user, password)
	uri := fmt.Sprintf("amqp://%s@%s:%d/%s", userinfo.String(), host, port, url.PathEscape(vhost))
	if _, err := url.Parse(uri); err != nil {
		return "", fmt.Errorf("RABBITMQ_HOST %q and RABBITMQ_PORT %d do not form a valid URL", host, port)
	}
	return uri, nil
}

// WaitDepth polls the number of ready messages in queue until it is at least
// want or timeout has passed. It returns the last count it read.
//
// An unconfirmed publish may return before the broker has queued the
// message. A count read straight after it can still be the old one.
func WaitDepth(ch *amqp.Channel, queue string, want int, timeout time.Duration) (int, error) {
	deadline := time.Now().Add(timeout)
	for {
		depth, err := Depth(ch, queue)
		if err != nil {
			return 0, err
		}
		if depth >= want {
			return depth, nil
		}
		if time.Now().After(deadline) {
			return depth, fmt.Errorf("queue %s holds %d messages after %s, want %d", queue, depth, timeout, want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// Depth returns the number of ready messages in queue. It uses a passive
// declare, which reports on an existing queue and never creates one. The
// durable flag is set because every lab queue is durable.
func Depth(ch *amqp.Channel, queue string) (int, error) {
	q, err := ch.QueueDeclarePassive(queue, true, false, false, false, nil)
	if err != nil {
		return 0, fmt.Errorf("inspect queue %s: %w", queue, err)
	}
	return q.Messages, nil
}
