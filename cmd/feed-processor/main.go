// Command feed-processor reads the raw FIX messages the gateway publishes. It
// declares the input queue, decodes every message on the partition of its
// instrument and acknowledges it. The log counts the messages by type.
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
	"github.com/chaugiakhang193/go-mini-feed/internal/processor"
)

// inputConnectionName is the name the broker shows for the connection that
// consumes, and the consumer tag on it.
const inputConnectionName = "feed-processor-in"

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

// run consumes the input queue until ctx ends or the connection is lost.
func run(ctx context.Context, app *config.App, env *config.Env) error {
	in, err := rabbitmq.DialConsumer(ctx, rabbitmq.Config{
		Host:     env.RabbitMQHost,
		Port:     env.RabbitMQPort,
		User:     env.RabbitMQUser,
		Password: env.RabbitMQPassword,
		VHost:    app.RabbitMQ.VHost,
		Name:     inputConnectionName,
	}, inputQueue(app))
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

	_, runErr := processor.Run(ctx, in, processor.Config{
		Partitions:      app.Processor.Partitions,
		PartitionBuffer: app.Processor.PartitionBuffer,
		DrainTimeout:    drainTimeout,
	})
	// The answers of the workers go through this connection. It closes after
	// the last one.
	if err := in.Close(); err != nil {
		log.Printf("WARN op=consumer_close_failed err=%v", err)
	}
	return runErr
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
