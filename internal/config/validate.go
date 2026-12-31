package config

import (
	"errors"
	"fmt"
	"maps"
	"net/netip"
	"regexp"
	"slices"
)

// maxShortString is the byte limit for AMQP 0-9-1 short strings.
// Exchange names and routing keys use this format with a one-byte length.
const maxShortString = 255

// maxPrefetch is the largest prefetch count of basic.qos, a 16-bit field in
// AMQP 0-9-1. amqp091-go v1.15.0 truncates a larger int to 16 bits.
const maxPrefetch = 65535

// namePattern is the form of a market or a group name. Both become part of
// file paths and log keys.
var namePattern = regexp.MustCompile(`^[a-z][a-z0-9_]*$`)

// Validate reports every problem at once (errors.Join) rather than stopping
// at the first one, so a broken file can be fixed in a single pass.
func (a *App) Validate() error {
	var errs []error
	positive := func(name string, v int) {
		if v <= 0 {
			errs = append(errs, fmt.Errorf("%s must be > 0, got %d", name, v))
		}
	}
	nonEmpty := func(name, v string) {
		if v == "" {
			errs = append(errs, fmt.Errorf("%s is required", name))
		}
	}
	// A default Redis server has 16 logical databases, numbered 0-15.
	redisDB := func(name string, v int) {
		if v < 0 || v > 15 {
			errs = append(errs, fmt.Errorf("%s must be between 0 and 15, got %d", name, v))
		}
	}

	nonEmpty("rabbitmq.vhost", a.RabbitMQ.VHost)
	nonEmpty("rabbitmq.exchanges.raw", a.RabbitMQ.Exchanges.Raw)
	nonEmpty("rabbitmq.exchanges.matched", a.RabbitMQ.Exchanges.Matched)
	nonEmpty("rabbitmq.exchanges.bid_offer", a.RabbitMQ.Exchanges.BidOffer)
	nonEmpty("rabbitmq.input_queue", a.RabbitMQ.InputQueue)
	positive("rabbitmq.prefetch", a.RabbitMQ.Prefetch)
	if a.RabbitMQ.Prefetch > maxPrefetch {
		errs = append(errs, fmt.Errorf("rabbitmq.prefetch must be <= %d, got %d", maxPrefetch, a.RabbitMQ.Prefetch))
	}

	if a.Multiplexer.Enabled {
		positive("multiplexer.queue_size", a.Multiplexer.QueueSize)
		// Two replicas on one vhost would receive every message twice.
		seen := make(map[string]int)
		for i, r := range a.Multiplexer.Replicas {
			nonEmpty(fmt.Sprintf("multiplexer.replicas[%d].vhost", i), r.VHost)
			if r.VHost == a.RabbitMQ.VHost {
				errs = append(errs, fmt.Errorf("multiplexer.replicas[%d].vhost %q equals the primary vhost", i, r.VHost))
			}
			if first, ok := seen[r.VHost]; ok {
				errs = append(errs, fmt.Errorf("multiplexer.replicas[%d].vhost %q repeats replicas[%d]", i, r.VHost, first))
				continue
			}
			seen[r.VHost] = i
		}
	}

	redisDB("redis.secdef_db", a.Redis.SecDefDB)
	redisDB("redis.stock_info_db", a.Redis.StockInfoDB)
	redisDB("redis.pubsub_db", a.Redis.PubSubDB)

	positive("gateway.queue_size", a.Gateway.QueueSize)
	positive("gateway.read_buffer_bytes", a.Gateway.ReadBufferBytes)
	if a.Gateway.ReadDeadline <= 0 {
		errs = append(errs, fmt.Errorf("gateway.read_deadline must be > 0, got %s", a.Gateway.ReadDeadline))
	}
	nonEmpty("gateway.raw_log.dir", a.Gateway.RawLog.Dir)
	positive("gateway.raw_log.queue_size", a.Gateway.RawLog.QueueSize)

	positive("processor.partitions", a.Processor.Partitions)
	positive("processor.partition_buffer", a.Processor.PartitionBuffer)
	if len(a.Processor.BoardKeys) == 0 {
		errs = append(errs, errors.New("processor.board_keys needs at least one board"))
	}
	for _, board := range slices.Sorted(maps.Keys(a.Processor.BoardKeys)) {
		name := "processor.board_keys." + board
		key := a.Processor.BoardKeys[board]
		nonEmpty(name, key)
		if len(key) > maxShortString {
			errs = append(errs, fmt.Errorf("%s is %d bytes, the limit is %d", name, len(key), maxShortString))
		}
	}

	return errors.Join(errs...)
}

// Validate checks the market name and every group. A group name must match
// namePattern. The address must be an IPv4 multicast address (224.0.0.0/4).
// Names and address:port pairs must be unique so two listeners never read the
// same stream.
func (m *Multicast) Validate() error {
	var errs []error
	shortString := func(name, v string) {
		switch {
		case v == "":
			errs = append(errs, fmt.Errorf("%s is required", name))
		case len(v) > maxShortString:
			errs = append(errs, fmt.Errorf("%s is %d bytes, the limit is %d", name, len(v), maxShortString))
		}
	}

	if !namePattern.MatchString(m.Market) {
		errs = append(errs, fmt.Errorf("market %q (from the file name) must match %s", m.Market, namePattern))
	}
	if len(m.Groups) == 0 {
		errs = append(errs, errors.New("at least one group is required"))
	}

	names := make(map[string]int)
	endpoints := make(map[string]int)
	for i, g := range m.Groups {
		field := func(f string) string { return fmt.Sprintf("groups[%d].%s", i, f) }

		if g.Name == "" {
			errs = append(errs, fmt.Errorf("%s is required", field("name")))
		} else {
			if !namePattern.MatchString(g.Name) {
				errs = append(errs, fmt.Errorf("%s %q must match %s", field("name"), g.Name, namePattern))
			}
			if j, dup := names[g.Name]; dup {
				errs = append(errs, fmt.Errorf("%s %q duplicates groups[%d]", field("name"), g.Name, j))
			} else {
				names[g.Name] = i
			}
		}

		addr, err := netip.ParseAddr(g.Address)
		switch {
		case err != nil:
			errs = append(errs, fmt.Errorf("%s %q is not an IP address", field("address"), g.Address))
		case !addr.Is4():
			errs = append(errs, fmt.Errorf("%s %q is not IPv4", field("address"), g.Address))
		case !addr.IsMulticast():
			errs = append(errs, fmt.Errorf("%s %q is not a multicast address (224.0.0.0/4)", field("address"), g.Address))
		}

		if g.Port < 1 || g.Port > 65535 {
			errs = append(errs, fmt.Errorf("%s %d is out of range 1-65535", field("port"), g.Port))
		}

		endpoint := fmt.Sprintf("%s:%d", g.Address, g.Port)
		if j, dup := endpoints[endpoint]; dup {
			errs = append(errs, fmt.Errorf("%s %s duplicates groups[%d]", field("address:port"), endpoint, j))
		} else {
			endpoints[endpoint] = i
		}

		if g.RawLog == nil {
			errs = append(errs, fmt.Errorf("%s is required (true or false)", field("raw_log")))
		}
		shortString(field("exchange"), g.Exchange)
		shortString(field("routing_key"), g.RoutingKey)
	}

	return errors.Join(errs...)
}
