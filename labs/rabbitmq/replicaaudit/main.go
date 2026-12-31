// Command replicaaudit checks the copy feed-gateway publishes to a replica
// vhost against what reached the primary vhost.
//
// The setup phase binds a queue to the raw exchange in both vhosts and purges
// it. After a gateway run, the audit phase drains both queues and reads the
// MsgType (35) and MsgSeqNum (34) of every message. Each simulator stream
// numbers its own messages, and each stream has its own MsgType.
//
// The replica may miss messages. A full replica queue, an open breaker and a
// failed publish all drop one. What reaches the replica must be a subsequence
// of what reached the primary, message by message. A seq can occur more than
// once in a stream, for example when the simulator runs twice, and each
// occurrence is a message of its own. Every count of the comparison is a
// number of messages. The verdict line is verdict=ok when no replica stream
// has an order break and no replica message is extra. Otherwise it is
// verdict=fail and the exit code is 1.
//
// From the repository root with the local stack up (make up):
//
//	go run ./labs/rabbitmq/replicaaudit -phase setup
//	(run feed-gateway with multiplexer.enabled and feed-sim)
//	go run ./labs/rabbitmq/replicaaudit -phase audit
package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"slices"
	"strconv"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/chaugiakhang193/go-mini-feed/internal/cli"
	"github.com/chaugiakhang193/go-mini-feed/internal/config"
	"github.com/chaugiakhang193/go-mini-feed/internal/fix"
	"github.com/chaugiakhang193/go-mini-feed/labs/rabbitmq/internal/rmqlab"
)

const auditQueue = "LAB_replica_audit"

func main() {
	phase := flag.String("phase", "", "setup or audit")
	configPath := flag.String("config", "configs/config.yaml", "gateway configuration that names the vhosts and the raw exchange")
	idle := flag.Duration("idle", 2*time.Second, "stop reading a queue once no message has arrived for this long")
	if err := cli.Parse(); err != nil {
		log.Fatal(err)
	}

	app, err := config.LoadApp(*configPath)
	if err != nil {
		log.Fatal(err)
	}
	if len(app.Multiplexer.Replicas) == 0 {
		log.Fatalf("%s lists no multiplexer.replicas", *configPath)
	}
	primary := app.RabbitMQ.VHost
	replica := app.Multiplexer.Replicas[0].VHost

	switch *phase {
	case "setup":
		for _, vhost := range []string{primary, replica} {
			setup(vhost, app.RabbitMQ.Exchanges.Raw)
		}
	case "audit":
		if !audit(primary, replica, *idle) {
			os.Exit(1)
		}
	default:
		log.Fatalf("-phase must be setup or audit, got %q", *phase)
	}
}

// setup declares the raw exchange the way feed-gateway does (durable topic),
// binds auditQueue to every routing key and purges it.
func setup(vhost, exchange string) {
	conn := dial(vhost)
	defer conn.Close()
	ch := openChannel(conn)
	defer ch.Close()

	if err := ch.ExchangeDeclare(exchange, "topic", true, false, false, false, nil); err != nil {
		log.Fatalf("declare exchange %s in %s: %v", exchange, vhost, err)
	}
	if _, err := ch.QueueDeclare(auditQueue, true, false, false, false, nil); err != nil {
		log.Fatalf("declare queue %s in %s: %v", auditQueue, vhost, err)
	}
	if err := ch.QueueBind(auditQueue, "#", exchange, false, nil); err != nil {
		log.Fatalf("bind %s to %s in %s: %v", auditQueue, exchange, vhost, err)
	}
	purged, err := ch.QueuePurge(auditQueue, false)
	if err != nil {
		log.Fatalf("purge %s in %s: %v", auditQueue, vhost, err)
	}
	fmt.Printf("setup vhost=%s exchange=%s queue=%s purged=%d\n", vhost, exchange, auditQueue, purged)
}

// audit drains auditQueue in both vhosts, prints the tallies and the
// comparison per MsgType and reports whether the replica passed.
func audit(primary, replica string, idle time.Duration) bool {
	primarySeqs := drain(primary, idle)
	replicaSeqs := drain(replica, idle)

	types := make([]string, 0, len(primarySeqs))
	for msgType := range primarySeqs {
		types = append(types, msgType)
	}
	for msgType := range replicaSeqs {
		if _, ok := primarySeqs[msgType]; !ok {
			types = append(types, msgType)
		}
	}
	slices.Sort(types)

	var total comparison
	for _, msgType := range types {
		c := compareStreams(primarySeqs[msgType], replicaSeqs[msgType])
		printTally(primary, msgType, c.primary)
		printTally(replica, msgType, c.replica)
		fmt.Printf("compare msg_type=%s matched_msgs=%d missing_msgs=%d extra_msgs=%d replica_order_breaks=%d\n",
			msgType, c.matched, c.missing, c.extra, c.orderBreaks)
		total.add(c)
	}
	fmt.Printf("total primary_msgs=%d replica_msgs=%d matched_msgs=%d missing_msgs=%d extra_msgs=%d replica_order_breaks=%d\n",
		total.primary.count, total.replica.count, total.matched, total.missing, total.extra, total.orderBreaks)
	if total.ok() {
		fmt.Println("verdict=ok")
		return true
	}
	fmt.Println("verdict=fail")
	return false
}

func printTally(vhost, msgType string, t tally) {
	fmt.Printf("vhost=%s msg_type=%s count=%d gaps=%d out_of_order=%d duplicates=%d\n",
		vhost, msgType, t.count, t.gaps, t.outOfOrder, t.duplicates)
}

// drain consumes auditQueue in vhost with automatic acknowledgement until no
// message has arrived for idle. It returns the MsgSeqNum values per MsgType in
// arrival order. A body that is not a valid FIX message with a numeric
// MsgSeqNum is counted and skipped.
func drain(vhost string, idle time.Duration) map[string][]int {
	conn := dial(vhost)
	defer conn.Close()
	ch := openChannel(conn)
	defer ch.Close()

	deliveries, err := ch.Consume(auditQueue, "", true, false, false, false, nil)
	if err != nil {
		log.Fatalf("consume %s in %s: %v", auditQueue, vhost, err)
	}
	seqs := make(map[string][]int)
	unparsed := 0
	timer := time.NewTimer(idle)
	defer timer.Stop()
	for {
		select {
		case d, ok := <-deliveries:
			if !ok {
				log.Fatalf("delivery channel of %s in %s closed by the library", auditQueue, vhost)
			}
			msgType, seq, err := parse(d.Body)
			if err != nil {
				unparsed++
			} else {
				seqs[msgType] = append(seqs[msgType], seq)
			}
			timer.Reset(idle)
		case <-timer.C:
			if unparsed > 0 {
				fmt.Printf("vhost=%s unparsed=%d\n", vhost, unparsed)
			}
			return seqs
		}
	}
}

// parse returns the MsgType and MsgSeqNum of a raw FIX message.
func parse(body []byte) (string, int, error) {
	m, err := fix.Decode(body)
	if err != nil {
		return "", 0, err
	}
	text, ok := m.Get(fix.TagMsgSeqNum)
	if !ok {
		return "", 0, fmt.Errorf("message has no tag %d", fix.TagMsgSeqNum)
	}
	seq, err := strconv.Atoi(text)
	if err != nil {
		return "", 0, fmt.Errorf("tag %d: %w", fix.TagMsgSeqNum, err)
	}
	return m.MsgType(), seq, nil
}

// tally describes one stream in arrival order. A gap is a seq more than one
// above the highest seq seen so far, counted once however many seqs it skips.
// A duplicate repeats a seq already seen. An out-of-order seq is new and lower
// than the highest seq seen so far.
type tally struct {
	count, gaps, outOfOrder, duplicates int
}

// tallyOf counts the gaps, out-of-order and repeated seqs of one stream. The
// stream is expected to start at seq 1.
func tallyOf(seqs []int) tally {
	t := tally{count: len(seqs)}
	seen := make(map[int]bool, len(seqs))
	highest := 0
	for _, seq := range seqs {
		switch {
		case seen[seq]:
			t.duplicates++
		case seq < highest:
			t.outOfOrder++
		case seq > highest+1:
			t.gaps++
		}
		seen[seq] = true
		highest = max(highest, seq)
	}
	return t
}

// comparison holds the tallies of one stream in both vhosts and how the
// replica copy differs from the primary. Every count is a number of messages.
// A matched replica message pairs with a primary message, in primary order.
// Missing is the number of primary messages left without a pair. An order
// break is a replica message whose seq the primary has only at positions
// before the latest pair. Extra is a replica message whose seq the primary
// never had.
type comparison struct {
	primary, replica                     tally
	matched, missing, extra, orderBreaks int
}

// compareStreams pairs the replica messages of one stream with its primary
// messages. Each replica message takes the earliest primary message with the
// same seq after the latest pair. The earliest one leaves the most primary
// messages for the replica messages that follow.
func compareStreams(primary, replica []int) comparison {
	c := comparison{primary: tallyOf(primary), replica: tallyOf(replica)}

	positions := make(map[int][]int, len(primary))
	for i, seq := range primary {
		positions[seq] = append(positions[seq], i)
	}

	next := 0
	for _, seq := range replica {
		at, ok := positions[seq]
		if !ok {
			c.extra++
			continue
		}
		k, _ := slices.BinarySearch(at, next)
		if k == len(at) {
			c.orderBreaks++
			continue
		}
		c.matched++
		next = at[k] + 1
	}
	c.missing = len(primary) - c.matched
	return c
}

// ok reports whether the replica stream is the primary stream in the same
// order with some messages left out. Missing messages are allowed.
func (c comparison) ok() bool {
	return c.orderBreaks == 0 && c.extra == 0
}

func (c *comparison) add(o comparison) {
	c.primary.count += o.primary.count
	c.replica.count += o.replica.count
	c.matched += o.matched
	c.missing += o.missing
	c.extra += o.extra
	c.orderBreaks += o.orderBreaks
}

func dial(vhost string) *amqp.Connection {
	conn, err := rmqlab.DialVhost(vhost)
	if err != nil {
		log.Fatalf("vhost %s: %v", vhost, err)
	}
	return conn
}

func openChannel(conn *amqp.Connection) *amqp.Channel {
	ch, err := conn.Channel()
	if err != nil {
		log.Fatalf("open channel: %v", err)
	}
	return ch
}
