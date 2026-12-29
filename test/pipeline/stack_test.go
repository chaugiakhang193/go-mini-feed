package pipeline

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/joho/godotenv"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/chaugiakhang193/go-mini-feed/internal/config"
	"github.com/chaugiakhang193/go-mini-feed/internal/multicast"
	"github.com/chaugiakhang193/go-mini-feed/internal/sim"
)

const (
	repoRoot = "../.."

	// boardKey is the routing key of the only board in the configuration of
	// the test. feed-consumer names its queue after it.
	boardKey     = "it_pipeline_main"
	tradesQueue  = "LAB_demo_trades_" + boardKey
	inputQueue   = "it_pipeline_input"
	quotesQueue  = "it_pipeline_quotes"
	copiesQueue  = "it_pipeline_copies"
	redisChannel = "it_pipeline_match"

	// The databases differ from the ones in configs/config.yaml. The simulator
	// always starts with the same instrument, and a processor in use on the
	// same Redis keeps its record under the same key.
	definitionDB = 14
	dayDB        = 15

	arrivalLimit = 10 * time.Second
)

// binDir holds the programs TestMain has built.
var binDir string

func integration() bool { return os.Getenv("RABBITMQ_INTEGRATION") == "1" }

func TestMain(m *testing.M) {
	if !integration() {
		os.Exit(m.Run())
	}
	os.Exit(buildAndRun(m))
}

// buildAndRun builds the programs once for all tests. The race detector is on
// in them too. A program that finds a race ends with status 66.
func buildAndRun(m *testing.M) int {
	// go test puts the test binary into a work directory and removes that
	// directory even when the test was killed.
	exe, err := os.Executable()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	dir, err := os.MkdirTemp(filepath.Dir(exe), "programs")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer os.RemoveAll(dir)
	build := exec.Command("go", "build", "-race", "-buildvcs=false", "-o", dir, "./cmd/...")
	build.Dir = repoRoot
	if out, err := build.CombinedOutput(); err != nil {
		fmt.Fprintf(os.Stderr, "build the programs: %v\n%s", err, out)
		return 1
	}
	binDir = dir
	return m.Run()
}

// stack is the configuration one test runs the programs with. Every exchange,
// queue, channel and record in it belongs to the test.
type stack struct {
	env       *config.Env
	app       *config.App
	groups    *config.Multicast
	dir       string
	appFile   string
	groupFile string
	// instrument is the one the simulator starts with. The processor keeps its
	// records under recordKey.
	instrument sim.Instrument
	recordKey  string
}

// newStack skips the test unless RABBITMQ_INTEGRATION=1. It writes the
// configuration files and removes what an interrupted run has left on the
// broker and in Redis. The end of the test removes it again.
func newStack(t *testing.T) *stack {
	t.Helper()
	if !integration() {
		t.Skip("set RABBITMQ_INTEGRATION=1 and start the stack (make up) to run this test")
	}
	// The programs inherit the variables. A missing .env is fine when they are
	// already in the environment.
	_ = godotenv.Load(filepath.Join(repoRoot, ".env"))
	env, err := config.LoadEnv()
	require.NoError(t, err)
	app, err := config.LoadApp(filepath.Join(repoRoot, "configs/config.yaml"))
	require.NoError(t, err)
	groups, err := config.LoadMulticast(filepath.Join(repoRoot, "configs/multicast/demo.yaml"))
	require.NoError(t, err)

	s := &stack{env: env, app: app, groups: groups, dir: t.TempDir()}
	app.RabbitMQ.Exchanges = config.Exchanges{Raw: "it_pipeline_raw", Matched: "it_pipeline_matched", BidOffer: "it_pipeline_bid_offer"}
	app.RabbitMQ.InputQueue = inputQueue
	app.Redis.SecDefDB, app.Redis.StockInfoDB = definitionDB, dayDB
	app.Gateway.RawLog.Dir = filepath.Join(s.dir, "raw")
	app.Processor.BoardKeys = map[string]string{"MAIN": boardKey}
	s.appFile = s.writeApp(t, func(*config.App) {})
	for i, port := range freePorts(t, len(groups.Groups)) {
		groups.Groups[i].Port = port
		groups.Groups[i].Exchange = app.RabbitMQ.Exchanges.Raw
	}
	s.groupFile = s.writeGroups(t, groups)

	instruments, err := sim.Instruments(1, rand.New(rand.NewPCG(1, 0)))
	require.NoError(t, err)
	s.instrument = instruments[0]
	s.recordKey = "MAIN:" + s.instrument.SecurityID

	s.clean(t)
	t.Cleanup(func() { s.clean(t) })
	return s
}

// clean deletes the exchanges and queues of the test in every vhost and its
// records in Redis. Deleting what does not exist is not an error.
func (s *stack) clean(t *testing.T) {
	t.Helper()
	x := s.app.RabbitMQ.Exchanges
	for _, vhost := range []string{s.app.RabbitMQ.VHost, s.app.Multiplexer.Replicas[0].VHost} {
		ch := s.channel(t, vhost)
		for _, queue := range []string{inputQueue, tradesQueue, quotesQueue, copiesQueue} {
			_, err := ch.QueueDelete(queue, false, false, false)
			require.NoError(t, err)
		}
		for _, exchange := range []string{x.Raw, x.Matched, x.BidOffer} {
			require.NoError(t, ch.ExchangeDelete(exchange, false, false))
		}
	}
	for _, db := range []int{definitionDB, dayDB} {
		// t.Context has ended when a cleanup runs.
		require.NoError(t, s.redis(t, db).Del(context.Background(), s.recordKey).Err())
	}
}

// writeApp writes the configuration with change applied to a file of its own
// and returns the path.
func (s *stack) writeApp(t *testing.T, change func(*config.App)) string {
	t.Helper()
	app := *s.app
	change(&app)
	return writeYAML(t, "config.yaml", app)
}

// writeGroups writes a group file. The file name is the market.
func (s *stack) writeGroups(t *testing.T, groups *config.Multicast) string {
	t.Helper()
	return writeYAML(t, s.groups.Market+".yaml", groups)
}

func writeYAML(t *testing.T, name string, value any) string {
	t.Helper()
	body, err := yaml.Marshal(value)
	require.NoError(t, err)
	path := filepath.Join(t.TempDir(), name)
	require.NoError(t, os.WriteFile(path, body, 0o600))
	return path
}

// channel opens a channel in vhost on a connection of its own.
func (s *stack) channel(t *testing.T, vhost string) *amqp.Channel {
	t.Helper()
	uri := url.URL{
		Scheme: "amqp",
		User:   url.UserPassword(s.env.RabbitMQUser, s.env.RabbitMQPassword),
		Host:   net.JoinHostPort(s.env.RabbitMQHost, strconv.Itoa(s.env.RabbitMQPort)),
	}
	conn, err := amqp.DialConfig(uri.String(), amqp.Config{Vhost: vhost})
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	ch, err := conn.Channel()
	require.NoError(t, err)
	return ch
}

// tap binds queue to exchange and returns a function that drains it. The
// exchange is declared the way the programs do it.
func (s *stack) tap(t *testing.T, vhost, exchange, queue string) func(want int) [][]byte {
	t.Helper()
	ch := s.channel(t, vhost)
	require.NoError(t, ch.ExchangeDeclare(exchange, "topic", true, false, false, false, nil))
	_, err := ch.QueueDeclare(queue, true, false, false, false, nil)
	require.NoError(t, err)
	require.NoError(t, ch.QueueBind(queue, "#", exchange, false, nil))
	return func(want int) [][]byte {
		t.Helper()
		return s.drain(t, ch, queue, want)
	}
}

// drain waits for want messages and returns every body in the queue.
func (s *stack) drain(t *testing.T, ch *amqp.Channel, queue string, want int) [][]byte {
	t.Helper()
	var bodies [][]byte
	require.Eventually(t, func() bool {
		for {
			m, ok, err := ch.Get(queue, true)
			if err != nil || !ok {
				return len(bodies) >= want
			}
			bodies = append(bodies, m.Body)
		}
	}, arrivalLimit, 10*time.Millisecond, "queue %s did not get %d messages", queue, want)
	return bodies
}

func (s *stack) redis(t *testing.T, db int) *redis.Client {
	t.Helper()
	client := redis.NewClient(&redis.Options{Addr: s.env.RedisAddr, Password: s.env.RedisPassword, DB: db})
	t.Cleanup(func() { client.Close() })
	return client
}

// subscribe returns once Redis has confirmed the subscription. A message
// published before that is lost.
func (s *stack) subscribe(t *testing.T) *redis.PubSub {
	t.Helper()
	sub := s.redis(t, 0).Subscribe(t.Context(), redisChannel)
	t.Cleanup(func() { sub.Close() })
	_, err := sub.Receive(t.Context())
	require.NoError(t, err)
	return sub
}

// record decodes the record of the instrument in db.
func (s *stack) record(t *testing.T, db int, out any) {
	t.Helper()
	body, err := s.redis(t, db).Get(t.Context(), s.recordKey).Bytes()
	require.NoError(t, err, "record %s in db %d", s.recordKey, db)
	require.NoError(t, json.Unmarshal(body, out))
}

// sendOneTick runs the simulator with the one-tick scenario: a definition, a
// book and a trade.
func (s *stack) sendOneTick(t *testing.T) {
	t.Helper()
	s.runOneTick(t, s.groupFile)
}

// sendOneTickWithout sends the packets of group to a port no program listens
// on.
func (s *stack) sendOneTickWithout(t *testing.T, group string) {
	t.Helper()
	groups := *s.groups
	groups.Groups = slices.Clone(s.groups.Groups)
	i := slices.IndexFunc(groups.Groups, func(g config.Group) bool { return g.Name == group })
	require.NotEqual(t, -1, i, "no group %s", group)
	groups.Groups[i].Port = freePorts(t, 1)[0]
	s.runOneTick(t, s.writeGroups(t, &groups))
}

func (s *stack) runOneTick(t *testing.T, groupFile string) {
	t.Helper()
	p := s.start(t, "feed-sim", "-multicast", groupFile, "-scenario", "one-tick")
	p.waitForExit(t, startLimit)
	require.Zero(t, p.cmd.ProcessState.ExitCode())
	require.Contains(t, p.log(), "op=sim_done kind=price built=2 sent=2 ")
}

// requireMulticast fails the test when a datagram sent to a group does not
// come back to a socket on this host. The programs would start without an
// error there, and the test would only see that no trade arrives.
func requireMulticast(t *testing.T, env *config.Env) {
	t.Helper()
	const hint = "the pipeline needs an interface with the MULTICAST flag and a route to 239.255.0.0/16 on it (a default route is enough)"
	ifi, err := multicast.FindInterface(env.ServerIPAddress)
	require.NoError(t, err, hint)
	group := config.Group{Name: "check", Address: "239.255.10.9", Port: freePorts(t, 1)[0]}
	conn, _, err := multicast.Join(group, ifi, 65536)
	require.NoError(t, err, hint)
	defer conn.Close()
	sender, err := net.DialUDP("udp4", nil, &net.UDPAddr{IP: net.ParseIP(group.Address), Port: group.Port})
	require.NoError(t, err, hint)
	defer sender.Close()
	_, err = sender.Write([]byte("check"))
	require.NoError(t, err, hint)
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(2*time.Second)))
	_, err = conn.Read(make([]byte, 16))
	require.NoError(t, err, hint)
}

// freePorts returns n different UDP ports that were free a moment ago.
func freePorts(t *testing.T, n int) []int {
	t.Helper()
	ports := make([]int, n)
	for i := range ports {
		conn, err := net.ListenUDP("udp4", &net.UDPAddr{})
		require.NoError(t, err)
		// The sockets stay open until all ports are chosen.
		defer conn.Close()
		ports[i] = conn.LocalAddr().(*net.UDPAddr).Port
	}
	return ports
}
