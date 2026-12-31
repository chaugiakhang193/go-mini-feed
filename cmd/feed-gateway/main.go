// Command feed-gateway receives the multicast groups of one market. It joins
// every group on the interface that owns SERVER_IP_ADDRESS, keeps the raw
// packets of the groups marked raw_log, and publishes every packet unchanged
// to the exchange and routing key of its group. With -print-config it prints
// the resolved configuration and exits.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/joho/godotenv"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/chaugiakhang193/go-mini-feed/internal/broker"
	"github.com/chaugiakhang193/go-mini-feed/internal/broker/multiplexer"
	"github.com/chaugiakhang193/go-mini-feed/internal/broker/rabbitmq"
	"github.com/chaugiakhang193/go-mini-feed/internal/cli"
	"github.com/chaugiakhang193/go-mini-feed/internal/config"
	"github.com/chaugiakhang193/go-mini-feed/internal/gateway"
	"github.com/chaugiakhang193/go-mini-feed/internal/logger"
	"github.com/chaugiakhang193/go-mini-feed/internal/monitor"
	"github.com/chaugiakhang193/go-mini-feed/internal/multicast"
)

// connectionName is the name the broker shows for the gateway connection.
const connectionName = "feed-gateway"

// replicaConnectionName is the name the broker shows for each replica
// connection.
const replicaConnectionName = "feed-gateway-replica"

// drainTimeout bounds how long the gateway keeps publishing what is queued
// after Ctrl+C. A broker that is down at that moment does not hold the
// process up.
const drainTimeout = 3 * time.Second

func main() {
	configPath := flag.String("config", "configs/config.yaml", "application config (structure file)")
	multicastPath := flag.String("multicast", "configs/multicast/demo.yaml", "multicast group file; its name is the market type")
	envFile := flag.String("env-file", ".env", "optional dotenv file loaded into the environment")
	httpAddr := flag.String("http", "127.0.0.1:9464", "address of /metrics and /health")
	printOnly := flag.Bool("print-config", false, "print the resolved configuration and exit")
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
	mc, err := config.LoadMulticast(*multicastPath)
	if err != nil {
		log.Fatal(err)
	}
	env, err := config.LoadEnv()
	if err != nil {
		log.Fatalf("environment:\n%v", err)
	}

	printConfig(os.Stdout, app, mc, env)
	if *printOnly {
		return
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	// Restore the default signal handlers when shutdown begins. AfterFunc runs
	// stop on a goroutine of its own. A signal that arrives after the default
	// handlers are back terminates the process at once, without the drain.
	context.AfterFunc(ctx, stop)

	ifi, err := multicast.FindInterface(env.ServerIPAddress)
	if err != nil {
		log.Fatalf("op=nic_select_failed server_ip=%s err=%v", env.ServerIPAddress, err)
	}
	nic := "default"
	if ifi != nil {
		nic = ifi.Name
	}
	log.Printf("op=nic_selected nic=%s", nic)

	// The broker is reached before any socket is opened. A wrong host, port,
	// vhost or password stops the start-up here.
	client, err := rabbitmq.Dial(ctx, rabbitmq.Config{
		Host:     env.RabbitMQHost,
		Port:     env.RabbitMQPort,
		User:     env.RabbitMQUser,
		Password: env.RabbitMQPassword,
		VHost:    app.RabbitMQ.VHost,
		Name:     connectionName,
		// The gateway may start before the processor has declared its queue.
		// The broker drops the packets then, and Mandatory makes that visible.
		Confirm:   true,
		Mandatory: true,
	})
	if stoppedAtStart(ctx, err) {
		return
	}
	if err != nil {
		log.Fatalf("op=broker_connect_failed host=%s port=%d vhost=%s err=%v",
			env.RabbitMQHost, env.RabbitMQPort, app.RabbitMQ.VHost, err)
	}
	log.Printf("op=broker_connected host=%s port=%d vhost=%s name=%s role=primary",
		env.RabbitMQHost, env.RabbitMQPort, app.RabbitMQ.VHost, connectionName)

	var b broker.Broker = client
	if app.Multiplexer.Enabled {
		replicas, err := dialReplicas(ctx, env, app.Multiplexer.Replicas)
		if err != nil {
			client.Close()
			if stoppedAtStart(ctx, err) {
				return
			}
			log.Fatalf("op=broker_connect_failed host=%s port=%d role=replica err=%v",
				env.RabbitMQHost, env.RabbitMQPort, err)
		}
		b = multiplexer.New(client, replicas, multiplexer.Config{QueueSize: app.Multiplexer.QueueSize})
	}

	meter := &gateway.Meter{}
	mon, err := monitor.Start(*httpAddr, monitor.Checks{"broker": client.Health}, meter.Metrics(), clientMetrics(client))
	if err != nil {
		b.Close()
		log.Fatalf("op=monitor_start_failed err=%v", err)
	}
	defer mon.Close()

	raw := logger.NewRaw(app.Gateway.RawLog.Dir, mc.Market, app.Gateway.RawLog.QueueSize)
	sources, conns, err := join(mc, ifi, app.Gateway, raw)
	if err != nil {
		raw.Close()
		b.Close()
		log.Fatalf("op=join_failed err=%v", err)
	}
	defer closeAll(conns)

	cfg := gateway.Config{
		QueueSize:    app.Gateway.QueueSize,
		DrainTimeout: drainTimeout,
		Routes:       routes(mc),
		Meter:        meter,
	}
	_, runErr := gateway.Run(ctx, b, cfg, sources)
	// Run returns after every listener has stopped. Nothing records any more,
	// and the raw log can close.
	rawErr := raw.Close()
	log.Printf("op=raw_log_closed dropped=%d lost=%d", raw.Dropped(), raw.Lost())
	// By the time the broker connections close, Run has counted unsent packets in unpublished.
	closeBroker(b.Close, client.Returned)
	if stoppedAtStart(ctx, runErr) {
		runErr = nil
	}
	if err := errors.Join(runErr, rawErr); err != nil {
		closeAll(conns)
		log.Fatalf("op=gateway_failed err=%v", err)
	}
}

// stoppedAtStart reports whether err only says that ctx has ended. That is the
// result of a Ctrl+C while the start-up waits for the broker. gateway.Run does
// not return the error of ctx once its sources run.
func stoppedAtStart(ctx context.Context, err error) bool {
	if ctx.Err() == nil || !errors.Is(err, context.Canceled) {
		return false
	}
	log.Printf("op=gateway_stopped phase=start")
	return true
}

func closeBroker(closeConnection func() error, returned func() uint64) {
	if err := closeConnection(); err != nil {
		log.Printf("WARN op=broker_close_failed err=%v", err)
	}
	// Close can collect more returns from the connection even when it reports an error.
	if n := returned(); n > 0 {
		log.Printf("WARN op=unroutable_total count=%d hint=no queue is bound for these messages", n)
	}
}

// clientMetrics returns the counts only the client of the primary knows.
func clientMetrics(client *rabbitmq.Client) prometheus.Collector {
	unroutable := monitor.Counter("feed_gateway_unroutable_total", "Packets the broker returned because no queue is bound for them.")
	return monitor.Snapshot([]monitor.Family{unroutable}, func(emit monitor.Emit) {
		emit(unroutable, float64(client.Returned()))
	})
}

// dialReplicas connects to every replica vhost with the host and credentials
// of the primary. A replica that cannot be reached at start-up is a
// configuration error, like a wrong primary vhost. The clients already open
// are closed, and the returned error stops the start-up. The breaker of the
// multiplexer handles an outage after start-up.
func dialReplicas(ctx context.Context, env *config.Env, cfgs []config.Replica) ([]multiplexer.Replica, error) {
	var replicas []multiplexer.Replica
	for _, r := range cfgs {
		client, err := rabbitmq.Dial(ctx, rabbitmq.Config{
			Host:     env.RabbitMQHost,
			Port:     env.RabbitMQPort,
			User:     env.RabbitMQUser,
			Password: env.RabbitMQPassword,
			VHost:    r.VHost,
			Name:     replicaConnectionName,
		})
		if err != nil {
			for _, open := range replicas {
				open.Broker.Close()
			}
			return nil, fmt.Errorf("replica: %w", err)
		}
		log.Printf("op=broker_connected host=%s port=%d vhost=%s name=%s role=replica",
			env.RabbitMQHost, env.RabbitMQPort, r.VHost, replicaConnectionName)
		replicas = append(replicas, multiplexer.Replica{Name: r.VHost, Broker: client})
	}
	return replicas, nil
}

// join opens one socket per group and logs the receive buffer each one got.
// On an error it closes the sockets already open.
func join(mc *config.Multicast, ifi *net.Interface, gw config.Gateway, raw *logger.Raw) ([]gateway.Source, []*net.UDPConn, error) {
	var sources []gateway.Source
	var conns []*net.UDPConn
	for _, g := range mc.Groups {
		conn, buf, err := multicast.Join(g, ifi, gw.ReadBufferBytes)
		if err != nil {
			closeAll(conns)
			return nil, nil, err
		}
		switch {
		case buf.Short():
			// The kernel caps the request at net.core.rmem_max without an
			// error. A burst larger than the granted size is dropped by the
			// kernel before the gateway can read it.
			log.Printf("WARN op=read_buffer group=%s requested=%d granted=%d hint=raise net.core.rmem_max",
				g.Name, buf.Requested, buf.Granted)
		case buf.Measured:
			log.Printf("op=read_buffer group=%s requested=%d granted=%d", g.Name, buf.Requested, buf.Granted)
		default:
			log.Printf("op=read_buffer group=%s requested=%d granted=unknown", g.Name, buf.Requested)
		}
		conns = append(conns, conn)
		sources = append(sources, multicast.NewListener(g.Name, conn, gw.ReadDeadline, recorderFor(g, raw)))
	}
	return sources, conns, nil
}

// routes maps each group name to the exchange and routing key of its file
// entry.
func routes(mc *config.Multicast) map[string]gateway.Route {
	byGroup := make(map[string]gateway.Route, len(mc.Groups))
	for _, g := range mc.Groups {
		byGroup[g.Name] = gateway.Route{Exchange: g.Exchange, RoutingKey: g.RoutingKey}
	}
	return byGroup
}

// recorderFor returns raw for a group whose raw_log is on, and a nil
// interface otherwise. Returning a nil *logger.Raw would give a non-nil
// interface, and the listener would call Record on it.
func recorderFor(g config.Group, raw *logger.Raw) multicast.Recorder {
	if !g.RawLogEnabled() {
		return nil
	}
	return raw
}

func closeAll(conns []*net.UDPConn) {
	for _, c := range conns {
		c.Close()
	}
}

func printConfig(w io.Writer, app *config.App, mc *config.Multicast, env *config.Env) {
	nic := env.ServerIPAddress
	if nic == "" {
		nic = "(OS default interface)"
	}

	fmt.Fprintf(w, "market      %s\n", mc.Market)
	fmt.Fprintf(w, "rabbitmq    %s@%s:%d vhost=%s password=%s\n",
		env.RabbitMQUser, env.RabbitMQHost, env.RabbitMQPort, app.RabbitMQ.VHost, mask(env.RabbitMQPassword))
	if app.Multiplexer.Enabled {
		for _, r := range app.Multiplexer.Replicas {
			fmt.Fprintf(w, "replica     vhost=%s queue=%d\n", r.VHost, app.Multiplexer.QueueSize)
		}
	}
	fmt.Fprintf(w, "nic         %s\n", nic)
	fmt.Fprintf(w, "gateway     queue=%d read_buffer=%d deadline=%s raw_log=%s\n",
		app.Gateway.QueueSize, app.Gateway.ReadBufferBytes, app.Gateway.ReadDeadline, app.Gateway.RawLog.Dir)
	fmt.Fprintf(w, "groups      %d\n", len(mc.Groups))
	for _, g := range mc.Groups {
		fmt.Fprintf(w, "  %-20s %s:%d raw_log=%-5t -> %s [%s]\n",
			g.Name, g.Address, g.Port, g.RawLogEnabled(), g.Exchange, g.RoutingKey)
	}
}

func mask(secret string) string {
	if secret == "" {
		return "(empty)"
	}
	return "******"
}
