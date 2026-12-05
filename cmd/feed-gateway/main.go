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

	"github.com/chaugiakhang193/go-mini-feed/internal/broker/rabbitmq"
	"github.com/chaugiakhang193/go-mini-feed/internal/config"
	"github.com/chaugiakhang193/go-mini-feed/internal/gateway"
	"github.com/chaugiakhang193/go-mini-feed/internal/logger"
	"github.com/chaugiakhang193/go-mini-feed/internal/multicast"
)

// connectionName is the name the broker shows for the gateway connection.
const connectionName = "feed-gateway"

// drainTimeout bounds how long the gateway keeps publishing what is queued
// after Ctrl+C. A broker that is down at that moment does not hold the
// process up.
const drainTimeout = 3 * time.Second

func main() {
	configPath := flag.String("config", "configs/config.yaml", "application config (structure layer)")
	multicastPath := flag.String("multicast", "configs/multicast/demo.yaml", "multicast group file; its name is the market type")
	envFile := flag.String("env-file", ".env", "optional dotenv file loaded into the environment")
	printOnly := flag.Bool("print-config", false, "print the resolved configuration and exit")
	flag.Parse()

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
	})
	if err != nil {
		log.Fatalf("op=broker_connect_failed host=%s port=%d vhost=%s err=%v",
			env.RabbitMQHost, env.RabbitMQPort, app.RabbitMQ.VHost, err)
	}
	log.Printf("op=broker_connected host=%s port=%d vhost=%s name=%s",
		env.RabbitMQHost, env.RabbitMQPort, app.RabbitMQ.VHost, connectionName)

	raw := logger.NewRaw(app.Gateway.RawLog.Dir, mc.Market, app.Gateway.RawLog.QueueSize)
	sources, conns, err := join(mc, ifi, app.Gateway, raw)
	if err != nil {
		raw.Close()
		client.Close()
		log.Fatalf("op=join_failed err=%v", err)
	}
	defer closeAll(conns)

	cfg := gateway.Config{
		QueueSize:    app.Gateway.QueueSize,
		DrainTimeout: drainTimeout,
		Routes:       routes(mc),
	}
	_, runErr := gateway.Run(ctx, client, cfg, sources)
	// Run returns after every listener has stopped. Nothing records any more,
	// and the raw log can close.
	rawErr := raw.Close()
	log.Printf("op=raw_log_closed dropped=%d", raw.Dropped())
	// By the time the broker connection closes, Run has counted unsent packets in unpublished.
	if err := client.Close(); err != nil {
		log.Printf("WARN op=broker_close_failed err=%v", err)
	}
	if err := errors.Join(runErr, rawErr); err != nil {
		closeAll(conns)
		log.Fatalf("op=gateway_failed err=%v", err)
	}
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
			fmt.Fprintf(w, "replica     vhost=%s pool=%d\n", r.VHost, app.Multiplexer.PoolSize)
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
