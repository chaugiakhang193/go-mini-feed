// Command feed-processor turns the raw FIX messages the gateway publishes into
// JSON. It declares the input queue and the output exchanges, handles every
// message on the partition of its instrument, publishes the trades and the
// quotes and then acknowledges the message. It keeps what it knows about the
// instruments in Redis and continues from there after a restart.
package main

import (
	"context"
	"errors"
	"flag"
	"io/fs"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/joho/godotenv"

	"github.com/chaugiakhang193/go-mini-feed/internal/broker/rabbitmq"
	"github.com/chaugiakhang193/go-mini-feed/internal/config"
	"github.com/chaugiakhang193/go-mini-feed/internal/fix"
	"github.com/chaugiakhang193/go-mini-feed/internal/instrument"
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
	flag.Parse()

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

	if err := run(ctx, app, env); err != nil {
		log.Fatalf("op=processor_failed err=%v", err)
	}
}

// run processes the input queue until ctx ends or a connection fails.
func run(ctx context.Context, app *config.App, env *config.Env) error {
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
	if err := store.Ping(ctx); err != nil {
		log.Printf("WARN op=store_unavailable addr=%s effect=records stay in memory until it is back err=%v", env.RedisAddr, err)
	}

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
	in, err := rabbitmq.DialConsumer(ctx, connection(app, env, inputConnectionName), inputQueue(app))
	if err != nil {
		return err
	}
	// The answers of the workers go through this connection. It closes after
	// processor.Run has returned and the last answer is sent.
	defer func() {
		if err := in.Close(); err != nil {
			log.Printf("WARN op=consumer_close_failed err=%v", err)
		}
	}()
	log.Printf("op=consumer_connected host=%s port=%d vhost=%s queue=%s prefetch=%d partitions=%d",
		env.RabbitMQHost, env.RabbitMQPort, app.RabbitMQ.VHost, app.RabbitMQ.InputQueue,
		app.RabbitMQ.Prefetch, app.Processor.Partitions)
	if app.Processor.PartitionBuffer < app.RabbitMQ.Prefetch {
		log.Printf("WARN op=partition_can_overflow prefetch=%d partition_buffer=%d effect=requeued messages lose their order",
			app.RabbitMQ.Prefetch, app.Processor.PartitionBuffer)
	}

	_, err = processor.Run(ctx, in, out, processor.Config{
		Partitions:      app.Processor.Partitions,
		PartitionBuffer: app.Processor.PartitionBuffer,
		DrainTimeout:    drainTimeout,
		NewHandlers:     func(int) map[string]processor.Handler { return handlers(app, store) },
	})
	return err
}

// handlers returns the handlers of one partition. They share a Tracker of
// their own. The Trackers of all partitions share store.
func handlers(app *config.App, store instrument.Store) map[string]processor.Handler {
	tracker := instrument.NewTracker(instrument.Topics{
		Trades:    app.RabbitMQ.Exchanges.Matched,
		Quotes:    app.RabbitMQ.Exchanges.BidOffer,
		BoardKeys: app.Processor.BoardKeys,
	}, store)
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
