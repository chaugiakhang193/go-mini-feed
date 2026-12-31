// Command feed-consumer is a downstream consumer of the trades. It binds a
// queue of its own to the trade exchange, adds the Unix time to every trade
// and publishes it on a Redis channel.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"log"
	"os"
	"os/signal"
	"slices"
	"syscall"

	"github.com/joho/godotenv"
	"github.com/redis/go-redis/v9"

	"github.com/chaugiakhang193/go-mini-feed/internal/broker/rabbitmq"
	"github.com/chaugiakhang193/go-mini-feed/internal/cli"
	"github.com/chaugiakhang193/go-mini-feed/internal/config"
	"github.com/chaugiakhang193/go-mini-feed/internal/relay"
)

const (
	connectionName = "feed-consumer"
	queuePrefix    = "LAB_demo_trades_"
	prefetch       = 100
)

func main() {
	configPath := flag.String("config", "configs/config.yaml", "application config (structure file)")
	envFile := flag.String("env-file", ".env", "optional dotenv file loaded into the environment")
	board := flag.String("board", "", "routing key of the only board to relay (default all boards)")
	channel := flag.String("channel", "match", "Redis channel to publish on")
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
	queue, err := tradeQueue(app, *board)
	if err != nil {
		log.Fatal(err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	// A second Ctrl+C ends the process at once.
	context.AfterFunc(ctx, stop)

	err = run(ctx, app, env, queue, *channel)
	if ctx.Err() != nil && errors.Is(err, context.Canceled) {
		// Ctrl+C came while the start-up waited for Redis or the broker.
		log.Printf("op=consumer_stopped phase=start")
		return
	}
	if err != nil {
		log.Fatalf("op=consumer_failed err=%v", err)
	}
}

// tradeQueue returns the queue for one board, or for all of them when board is
// empty. Each choice has a queue of its own. A durable queue keeps the
// bindings of earlier runs, and one queue for all choices would go on
// receiving the boards of the last one.
func tradeQueue(app *config.App, board string) (rabbitmq.Queue, error) {
	q := rabbitmq.Queue{
		Name:       queuePrefix + "all",
		Exchange:   app.RabbitMQ.Exchanges.Matched,
		BindingKey: "#",
		Prefetch:   prefetch,
	}
	if board == "" {
		return q, nil
	}
	var keys []string
	for _, key := range app.Processor.BoardKeys {
		keys = append(keys, key)
	}
	if !slices.Contains(keys, board) {
		slices.Sort(keys)
		return rabbitmq.Queue{}, fmt.Errorf("-board %q is not a routing key of processor.board_keys, want one of %q", board, keys)
	}
	q.Name, q.BindingKey = queuePrefix+board, board
	return q, nil
}

// quiet drops the log lines of the Redis library. The relay reports an outage
// once, and the library writes a line for every attempt.
type quiet struct{}

func (quiet) Printf(context.Context, string, ...any) {}

func run(ctx context.Context, app *config.App, env *config.Env, queue rabbitmq.Queue, channel string) error {
	redis.SetLogger(quiet{})
	out := redis.NewClient(&redis.Options{
		Addr:                  env.RedisAddr,
		Password:              env.RedisPassword,
		DB:                    app.Redis.PubSubDB,
		ContextTimeoutEnabled: true,
		// The relay retries and waits in between.
		MaxRetries: -1,
	})
	defer out.Close()
	if err := out.Ping(ctx).Err(); err != nil {
		// The client reports its own timeout when ctx ends during the wait.
		if ctx.Err() != nil {
			err = ctx.Err()
		}
		return fmt.Errorf("redis %s: %w", env.RedisAddr, err)
	}

	broker := rabbitmq.Config{
		Host:     env.RabbitMQHost,
		Port:     env.RabbitMQPort,
		User:     env.RabbitMQUser,
		Password: env.RabbitMQPassword,
		VHost:    app.RabbitMQ.VHost,
		Name:     connectionName,
	}
	in, err := rabbitmq.DialConsumer(ctx, broker, queue)
	if err != nil {
		return err
	}
	log.Printf("op=consumer_connected vhost=%s queue=%s binding_key=%s channel=%s", app.RabbitMQ.VHost, queue.Name, queue.BindingKey, channel)

	r := relay.New(func(ctx context.Context, body []byte) error {
		return out.Publish(ctx, channel, body).Err()
	})
	stats, err := r.Serve(ctx, in, func(ctx context.Context) (relay.Source, error) {
		return rabbitmq.RedialConsumer(ctx, broker, queue)
	})
	log.Printf("op=consumer_stopped relayed=%d copies=%d rejected=%d unsettled=%d", stats.Relayed, stats.Copies, stats.Rejected, stats.Unsettled)
	return err
}
