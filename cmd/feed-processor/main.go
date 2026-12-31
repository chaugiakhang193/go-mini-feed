// Command feed-processor turns the raw FIX messages the gateway publishes into
// JSON. It declares the input queue and the output exchanges, handles every
// message on the partition of its instrument, publishes the trades and the
// quotes and then acknowledges the message. It keeps what it knows about the
// instruments in Redis and continues from there after a restart. It receives no
// message before it has read them.
package main

import (
	"context"
	"errors"
	"flag"
	"io/fs"
	"log"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/joho/godotenv"

	"github.com/chaugiakhang193/go-mini-feed/internal/broker/rabbitmq"
	"github.com/chaugiakhang193/go-mini-feed/internal/cli"
	"github.com/chaugiakhang193/go-mini-feed/internal/config"
	"github.com/chaugiakhang193/go-mini-feed/internal/fix"
	"github.com/chaugiakhang193/go-mini-feed/internal/instrument"
	"github.com/chaugiakhang193/go-mini-feed/internal/monitor"
	"github.com/chaugiakhang193/go-mini-feed/internal/partition"
	"github.com/chaugiakhang193/go-mini-feed/internal/processor"
	"github.com/chaugiakhang193/go-mini-feed/internal/refstore"
)

// The names the broker shows for the two connections. The first is also the
// consumer tag. RabbitMQ blocks a connection that publishes too fast, and
// acknowledgements on the same connection would wait with it.
const (
	inputConnectionName  = "feed-processor-in"
	outputConnectionName = "feed-processor-out"
)

// drainTimeout bounds how long the workers keep handling what is queued after
// Ctrl+C. The broker delivers the messages left after that again.
const drainTimeout = 3 * time.Second

func main() {
	configPath := flag.String("config", "configs/config.yaml", "application config (structure file)")
	envFile := flag.String("env-file", ".env", "optional dotenv file loaded into the environment")
	httpAddr := flag.String("http", "127.0.0.1:9465", "address of /metrics and /health")
	if err := cli.Parse(); err != nil {
		log.Fatal(err)
	}

	// Variables already set in the environment win over the file.
	if err := godotenv.Load(*envFile); err != nil && !errors.Is(err, fs.ErrNotExist) {
		log.Fatalf("load %s: %v", *envFile, err)
	}
	app, err := config.LoadApp(*configPath)
	if err != nil {
		log.Fatal(err)
	}
	env, err := config.LoadEnv()
	if err != nil {
		log.Fatalf("environment:\n%v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	// The default handlers come back when shutdown begins. A second Ctrl+C
	// then ends the process without the drain.
	context.AfterFunc(ctx, stop)

	err = run(ctx, app, env, *httpAddr)
	if ctx.Err() != nil && errors.Is(err, context.Canceled) {
		// Ctrl+C came while the start-up waited for the broker or Redis.
		log.Printf("op=processor_stopped phase=start")
		return
	}
	if err != nil {
		log.Fatalf("op=processor_failed err=%v", err)
	}
}

// run waits for Redis and processes the input queue until ctx ends, Redis
// refuses the connection, or the broker refuses a connection or an output.
func run(ctx context.Context, app *config.App, env *config.Env, httpAddr string) error {
	// The records are written until the workers have returned, and this Close
	// comes after them.
	store := refstore.Open(refstore.Config{
		Addr:         env.RedisAddr,
		Password:     env.RedisPassword,
		DefinitionDB: app.Redis.SecDefDB,
		DayDB:        app.Redis.StockInfoDB,
	})
	defer func() {
		if err := store.Close(); err != nil {
			log.Printf("WARN op=store_close_failed err=%v", err)
		}
	}()

	output := connection(app, env, outputConnectionName)
	output.Confirm = true
	out, err := rabbitmq.Dial(ctx, output)
	if err != nil {
		return err
	}
	defer func() {
		if err := out.Close(); err != nil {
			log.Printf("WARN op=publisher_close_failed err=%v", err)
		}
	}()
	// A publish to an exchange that does not exist closes the channel.
	for _, exchange := range []string{app.RabbitMQ.Exchanges.Matched, app.RabbitMQ.Exchanges.BidOffer} {
		if err := out.DeclareExchange(ctx, exchange); err != nil {
			return err
		}
	}
	input := connection(app, env, inputConnectionName)
	in, err := rabbitmq.DialConsumer(ctx, input, inputQueue(app))
	if err != nil {
		return err
	}
	log.Printf("op=consumer_connected host=%s port=%d vhost=%s queue=%s prefetch=%d partitions=%d",
		env.RabbitMQHost, env.RabbitMQPort, app.RabbitMQ.VHost, app.RabbitMQ.InputQueue,
		app.RabbitMQ.Prefetch, app.Processor.Partitions)
	if app.Processor.PartitionBuffer < app.RabbitMQ.Prefetch {
		log.Printf("WARN op=partition_can_overflow prefetch=%d partition_buffer=%d effect=requeued messages lose their order",
			app.RabbitMQ.Prefetch, app.Processor.PartitionBuffer)
	}

	trackers := newTrackers(app, store)
	p := processor.New(processor.Config{
		Partitions:      app.Processor.Partitions,
		PartitionBuffer: app.Processor.PartitionBuffer,
		DrainTimeout:    drainTimeout,
		NewHandlers:     func(i int) map[string]processor.Handler { return handlers(trackers[i]) },
	})

	// While the processor subscribes again, current is still the lost consumer
	// and its check fails.
	var current atomic.Pointer[rabbitmq.Consumer]
	current.Store(in)
	mon, err := monitor.Start(httpAddr, monitor.Checks{
		"input":  func() error { return current.Load().Health() },
		"output": out.Health,
	}, p.Metrics())
	if err != nil {
		in.Close()
		return err
	}
	defer mon.Close()

	// The definitions may have come before the last restart, and Redis alone has
	// them then. A price packet handled without its definition is acknowledged
	// and lost. The queue exists by now and keeps what arrives during the wait.
	// With every record in memory Redis may go away after that.
	records, err := store.LoadAll(ctx)
	if err != nil {
		in.Close()
		return err
	}
	restore(trackers, records)

	return p.Serve(ctx, in, func(ctx context.Context) (processor.Connection, error) {
		next, err := rabbitmq.RedialConsumer(ctx, input, inputQueue(app))
		if err != nil {
			return nil, err
		}
		current.Store(next)
		return next, nil
	}, out)
}

// newTrackers returns one Tracker per partition. They share store.
func newTrackers(app *config.App, store instrument.Store) []*instrument.Tracker {
	trackers := make([]*instrument.Tracker, app.Processor.Partitions)
	for i := range trackers {
		trackers[i] = instrument.NewTracker(instrument.Topics{
			Trades:    app.RabbitMQ.Exchanges.Matched,
			Quotes:    app.RabbitMQ.Exchanges.BidOffer,
			BoardKeys: app.Processor.BoardKeys,
		}, store)
	}
	return trackers
}

// restore gives each record to the Tracker of the partition that gets the
// packets of the instrument.
func restore(trackers []*instrument.Tracker, records map[instrument.Key]instrument.Record) {
	for key, r := range records {
		trackers[partition.Index([]byte(key.SecurityID), len(trackers))].Restore(key, r)
	}
}

// handlers returns the handlers of one partition. They share tracker.
func handlers(tracker *instrument.Tracker) map[string]processor.Handler {
	return map[string]processor.Handler{
		fix.MsgSecurityDefinition: tracker.Define,
		fix.MsgIncrementalRefresh: tracker.Refresh,
	}
}

// connection returns the settings of one connection to the processor's vhost.
func connection(app *config.App, env *config.Env, name string) rabbitmq.Config {
	return rabbitmq.Config{
		Host:     env.RabbitMQHost,
		Port:     env.RabbitMQPort,
		User:     env.RabbitMQUser,
		Password: env.RabbitMQPassword,
		VHost:    app.RabbitMQ.VHost,
		Name:     name,
	}
}

// inputQueue is the queue of the processor. It gets every message of the raw
// exchange.
func inputQueue(app *config.App) rabbitmq.Queue {
	return rabbitmq.Queue{
		Name:       app.RabbitMQ.InputQueue,
		Exchange:   app.RabbitMQ.Exchanges.Raw,
		BindingKey: "#",
		Prefetch:   app.RabbitMQ.Prefetch,
	}
}
