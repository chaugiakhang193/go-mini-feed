package rabbitmq

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/chaugiakhang193/go-mini-feed/internal/broker"
)

const frameEnd = 0xCE

// method is an AMQP method, by class and method id.
type method struct{ class, id int }

// The methods a stall can hold.
var (
	startOk         = method{10, 11}
	tuneOk          = method{10, 31}
	connectionOpen  = method{10, 40}
	channelOpen     = method{20, 10}
	connectionClose = method{10, 50}
	exchangeDeclare = method{40, 10}
	queueDeclare    = method{50, 10}
	basicPublish    = method{60, 40}
	confirmSelect   = method{85, 10}
)

// stallSpec says how the fake broker stalls.
type stallSpec struct {
	held  int    // the connection, counted from 0, that is held
	at    method // the broker stops reading the held connection when this arrives
	beats bool   // send a heartbeat frame every 2 s
	drop  bool   // close the first connection at basic.publish instead of answering channel.close
	// refused is answered with channel.close and the code 406 on every
	// connection.
	refused method
	// blocked answers basic.publish with connection.blocked.
	blocked bool
	// end sees every method first. When ends is true, the broker sends last and
	// waits for the client to close. An empty last closes the connection at once.
	end func(n int, m method) (last []byte, ends bool)
	// noPlain offers only EXTERNAL on the connections after the first.
	noPlain bool
}

// stallServer is a fake broker on 127.0.0.1. It answers the handshake,
// channel.open, exchange.declare, confirm.select and connection.close. It
// sends no confirms and does not answer queue.declare. The held connection
// gets no answer and is not read until the test releases it. Then it is
// closed.
type stallServer struct {
	ln      net.Listener
	spec    stallSpec
	reached chan struct{}
	freed   chan struct{}
	once    sync.Once
	ended   chan struct{} // gets a value when the client ends a connection
}

// newStallServer starts the broker. The test ends it.
func newStallServer(t *testing.T, spec stallSpec) *stallServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	s := &stallServer{ln: ln, spec: spec, reached: make(chan struct{}, 1), freed: make(chan struct{}), ended: make(chan struct{}, 1)}
	go func() {
		for n := 0; ; n++ {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go s.answer(conn, n)
		}
	}()
	t.Cleanup(func() {
		s.release()
		ln.Close()
	})
	return s
}

// config returns the settings that dial the broker.
func (s *stallServer) config() Config {
	return Config{Host: "127.0.0.1", Port: s.ln.Addr().(*net.TCPAddr).Port, User: "lab", Password: "lab", VHost: "/lab"}
}

// release lets the held connection go.
func (s *stallServer) release() {
	s.once.Do(func() { close(s.freed) })
}

// waitUntilHeld fails the test when the held method does not arrive in 5 s.
func (s *stallServer) waitUntilHeld(t *testing.T) {
	t.Helper()
	select {
	case <-s.reached:
	case <-time.After(5 * time.Second):
		t.Fatal("the broker never received the held method")
	}
}

// waitUntilEnded fails the test when the client keeps its connection for 5 s.
func (s *stallServer) waitUntilEnded(t *testing.T) {
	t.Helper()
	select {
	case <-s.ended:
	case <-time.After(5 * time.Second):
		t.Fatal("the client left its connection open")
	}
}

// answer speaks AMQP 0-9-1 on the n-th connection. out serializes the writes
// to conn.
func (s *stallServer) answer(conn net.Conn, n int) {
	defer conn.Close()
	var out sync.Mutex
	quit := make(chan struct{})
	defer close(quit)
	if s.spec.beats {
		go s.heartbeats(conn, &out, quit)
	}
	if _, err := io.ReadFull(conn, make([]byte, 8)); err != nil { // the protocol header
		return
	}
	mechanisms := "PLAIN"
	if s.spec.noPlain && n > 0 {
		mechanisms = "EXTERNAL"
	}
	start := append([]byte{0, 9, 0, 0, 0, 0}, longstr(mechanisms)...) // version 0.9, no server properties
	writeMethod(&out, conn, 0, method{10, 10}, append(start, longstr("en_US")...))
	for {
		f, err := readFrame(conn)
		if err != nil || f.method == connectionClose {
			select {
			case s.ended <- struct{}{}:
			default:
			}
		}
		if err != nil {
			return
		}
		if n == s.spec.held && f.method == s.spec.at {
			select {
			case s.reached <- struct{}{}:
			default:
			}
			<-s.freed
			return
		}
		if s.spec.end != nil {
			if last, ends := s.spec.end(n, f.method); ends {
				if len(last) > 0 {
					_, _ = conn.Write(last)
					_, _ = io.Copy(io.Discard, conn)
				}
				return
			}
		}
		if !s.reply(&out, conn, n, f) {
			return
		}
	}
}

// reply answers one frame of the client. It returns false when the connection
// has to close.
func (s *stallServer) reply(out *sync.Mutex, conn io.Writer, n int, f frame) bool {
	if f.method == s.spec.refused && f.method != (method{}) {
		args := append([]byte{0x01, 0x96}, shortstr("refused")...)
		writeMethod(out, conn, f.channel, method{20, 40}, append(args, 0, 0, 0, 0))
		return true
	}
	switch f.method {
	case startOk:
		// connection.tune: channel-max 2047, frame-max 128 KiB, heartbeat 10 s
		writeMethod(out, conn, 0, method{10, 30}, []byte{0x07, 0xFF, 0x00, 0x02, 0x00, 0x00, 0, 10})
	case connectionOpen:
		writeMethod(out, conn, 0, method{10, 41}, shortstr(""))
	case connectionClose:
		writeMethod(out, conn, 0, method{10, 51}, nil)
		return false
	case channelOpen:
		// The reserved field is a long string here, unlike connection.open-ok.
		writeMethod(out, conn, f.channel, method{20, 11}, longstr(""))
	case exchangeDeclare:
		writeMethod(out, conn, f.channel, method{40, 11}, nil)
	case confirmSelect:
		writeMethod(out, conn, f.channel, method{85, 11}, nil)
	case basicPublish:
		if s.spec.blocked {
			writeMethod(out, conn, 0, method{10, 60}, shortstr("low on memory"))
			return true
		}
		// basic.publish has no reply. The first connection fails on it.
		if n > 0 {
			return true
		}
		if s.spec.drop {
			return false
		}
		// channel.close with 404, for the exchange of the publish
		args := append([]byte{0x01, 0x94}, shortstr("no such exchange")...)
		writeMethod(out, conn, f.channel, method{20, 40}, append(args, 0, 60, 0, 40))
	}
	return true
}

// heartbeats writes a heartbeat frame every 2 s until quit closes.
func (s *stallServer) heartbeats(conn io.Writer, out *sync.Mutex, quit <-chan struct{}) {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-quit:
			return
		case <-ticker.C:
			out.Lock()
			_, _ = conn.Write([]byte{8, 0, 0, 0, 0, 0, 0, frameEnd})
			out.Unlock()
		}
	}
}

// frame is one frame of the client. Only a method frame has a method.
type frame struct {
	channel uint16
	method  method
}

func readFrame(r io.Reader) (frame, error) {
	var head [7]byte
	if _, err := io.ReadFull(r, head[:]); err != nil {
		return frame{}, err
	}
	f := frame{channel: binary.BigEndian.Uint16(head[1:3])}
	payload := make([]byte, binary.BigEndian.Uint32(head[3:7]))
	if _, err := io.ReadFull(r, payload); err != nil {
		return frame{}, err
	}
	var end [1]byte
	if _, err := io.ReadFull(r, end[:]); err != nil {
		return frame{}, err
	}
	if end[0] != frameEnd {
		return frame{}, errors.New("bad frame end")
	}
	if head[0] == 1 {
		f.method = method{int(binary.BigEndian.Uint16(payload)), int(binary.BigEndian.Uint16(payload[2:]))}
	}
	return f, nil
}

// writeMethod writes a method frame. The payload is m followed by args.
func writeMethod(out *sync.Mutex, w io.Writer, channel uint16, m method, args []byte) {
	payload := binary.BigEndian.AppendUint16(nil, uint16(m.class))
	payload = binary.BigEndian.AppendUint16(payload, uint16(m.id))
	f := []byte{1}
	f = binary.BigEndian.AppendUint16(f, channel)
	f = binary.BigEndian.AppendUint32(f, uint32(len(payload)+len(args)))
	f = append(append(f, payload...), args...)
	out.Lock()
	defer out.Unlock()
	_, _ = w.Write(append(f, frameEnd))
}

// longstr and shortstr encode the two AMQP string types.
func longstr(s string) []byte {
	return append(binary.BigEndian.AppendUint32(nil, uint32(len(s))), s...)
}

func shortstr(s string) []byte {
	return append([]byte{byte(len(s))}, s...)
}

// assertUnblocked cancels the context and checks that the call on done returns
// its error within a second. A call that is still blocked after 5 s is
// released and fails the test here, before the go test timeout.
func assertUnblocked(t *testing.T, done <-chan error, cancel context.CancelFunc, release func()) error {
	t.Helper()
	cancel()
	at := time.Now()
	select {
	case err := <-done:
		assert.ErrorIs(t, err, context.Canceled)
		assert.Less(t, time.Since(at), time.Second, "time from cancel to return")
		return err
	case <-time.After(5 * time.Second):
	}
	release()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
	}
	t.Fatal("the call is still blocked 5 s after cancel")
	return nil
}

// publishUntilError publishes 64 KiB bodies until Publish returns an error,
// which it sends to done. Each nil return is one tick on progress.
func publishUntilError(ctx context.Context, c *Client, done chan<- error, progress chan<- struct{}) {
	for {
		err := c.Publish(ctx, broker.Envelope{Exchange: "ex", RoutingKey: "k", Body: make([]byte, 64<<10)})
		if err != nil {
			done <- err
			return
		}
		select {
		case progress <- struct{}{}:
		default:
		}
	}
}

// waitForBlockedWrite returns when no Publish has completed for 300 ms. It
// waits for one completed Publish first, so that a broker that answers
// nothing is not taken for a blocked write.
func waitForBlockedWrite(t *testing.T, progress <-chan struct{}) {
	t.Helper()
	select {
	case <-progress:
	case <-time.After(5 * time.Second):
		t.Fatal("no Publish completed")
	}
	for {
		select {
		case <-progress:
		case <-time.After(300 * time.Millisecond):
			return
		}
	}
}

func TestCancelUnblocksPublish(t *testing.T) {
	cases := []struct {
		name         string
		spec         stallSpec
		blockedWrite bool
	}{
		{"start_ok_is_never_answered", stallSpec{held: 1, at: startOk, drop: true}, false},
		{"channel_open_with_heartbeats", stallSpec{held: 1, at: channelOpen, drop: true, beats: true}, false},
		{"exchange_declare_with_heartbeats", stallSpec{held: 1, at: exchangeDeclare, drop: true, beats: true}, false},
		{"connection_close_of_the_failed_session_with_heartbeats", stallSpec{at: connectionClose, beats: true}, false},
		{"write_is_blocked", stallSpec{at: basicPublish}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			srv := newStallServer(t, tc.spec)
			c, err := Dial(context.Background(), srv.config())
			require.NoError(t, err)
			t.Cleanup(func() { _ = c.Close() })
			require.NoError(t, c.DeclareExchange(context.Background(), "ex"))
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan error, 1)
			progress := make(chan struct{}, 1)
			finished := make(chan struct{})
			go func() {
				defer close(finished)
				publishUntilError(ctx, c, done, progress)
			}()
			// Cleanups run last to first. This one runs before c.Close, so the
			// publishing goroutine has stopped using c when it closes.
			t.Cleanup(func() {
				cancel()
				srv.release()
				select {
				case <-finished:
				case <-time.After(5 * time.Second):
					t.Error("the publishing goroutine is still running 5 s after the release")
				}
			})
			if tc.blockedWrite {
				waitForBlockedWrite(t, progress)
			} else {
				srv.waitUntilHeld(t)
			}

			assertUnblocked(t, done, cancel, srv.release)
		})
	}
}

// The first exchange.declare is never answered, and the broker keeps sending
// heartbeats.
func TestCancelUnblocksDeclareExchange(t *testing.T) {
	t.Parallel()
	srv := newStallServer(t, stallSpec{at: exchangeDeclare, beats: true})
	c, err := Dial(context.Background(), srv.config())
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- c.DeclareExchange(ctx, "ex") }()
	srv.waitUntilHeld(t)

	assertUnblocked(t, done, cancel, srv.release)
}

// The connection breaks while the client waits for exchange.declare-ok. The
// library reports an error with the code 501 for that and not ErrClosed.
func TestDeclareExchangeReconnectsWhenTheConnectionBreaksBeforeTheAnswer(t *testing.T) {
	t.Parallel()
	srv := newStallServer(t, stallSpec{at: exchangeDeclare})
	c, err := Dial(context.Background(), srv.config())
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	done := make(chan error, 1)
	go func() { done <- c.DeclareExchange(context.Background(), "ex") }()
	srv.waitUntilHeld(t)

	srv.release()

	select {
	case err := <-done:
		assert.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("DeclareExchange has not returned")
	}
}

// The connection breaks with a message unconfirmed, and the next one gets no
// answer to channel.open.
func TestCancelUnblocksSync(t *testing.T) {
	t.Parallel()
	srv := newStallServer(t, stallSpec{held: 1, at: channelOpen, drop: true, beats: true})
	cfg := srv.config()
	cfg.Confirm = true
	c, err := Dial(context.Background(), cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	require.NoError(t, c.Publish(context.Background(), broker.Envelope{Exchange: "ex", RoutingKey: "k", Body: []byte("m1")}))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- c.Sync(ctx) }()
	srv.waitUntilHeld(t)

	assertUnblocked(t, done, cancel, srv.release)

	assert.Len(t, c.unconfirmed, 1, "the message waits for the next Sync")
}

// connection.start-ok gets no connection.tune.
func TestCancelUnblocksDial(t *testing.T) {
	t.Parallel()
	srv := newStallServer(t, stallSpec{at: startOk})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := Dial(ctx, srv.config())
		done <- err
	}()
	srv.waitUntilHeld(t)

	err := assertUnblocked(t, done, cancel, srv.release)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "dial 127.0.0.1:")
}

// The connection is open, and one request of the setup gets no answer.
func TestCancelUnblocksTheSetupOfAConnection(t *testing.T) {
	publisher := func(ctx context.Context, cfg Config) error {
		cfg.Confirm = true
		_, err := Dial(ctx, cfg)
		return err
	}
	consumer := func(ctx context.Context, cfg Config) error {
		_, err := DialConsumer(ctx, cfg, Queue{Name: "q", Exchange: "x", BindingKey: "#", Prefetch: 1})
		return err
	}
	cases := []struct {
		name string
		at   method
		dial func(context.Context, Config) error
	}{
		{"confirm_select", confirmSelect, publisher},
		{"exchange_declare", exchangeDeclare, consumer},
		{"queue_declare", queueDeclare, consumer},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			srv := newStallServer(t, stallSpec{at: tc.at})
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- tc.dial(ctx, srv.config()) }()
			srv.waitUntilHeld(t)

			assertUnblocked(t, done, cancel, srv.release)
		})
	}
}

func TestDialClosesTheConnectionWhenTheSetupIsRefused(t *testing.T) {
	for name, refused := range map[string]method{"channel_open": channelOpen, "confirm_select": confirmSelect} {
		t.Run(name, func(t *testing.T) {
			srv := newStallServer(t, stallSpec{held: -1, refused: refused})
			cfg := srv.config()
			cfg.Confirm = true

			_, err := Dial(context.Background(), cfg)

			var refusal *amqp.Error
			require.ErrorAs(t, err, &refusal)
			assert.Equal(t, amqp.PreconditionFailed, refusal.Code)
			srv.waitUntilEnded(t)
		})
	}
}

// A queue that exists with other arguments is refused every time.
func TestRedialConsumerGivesUpOnARefusedQueue(t *testing.T) {
	srv := newStallServer(t, stallSpec{held: -1, refused: queueDeclare})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err := RedialConsumer(ctx, srv.config(), Queue{Name: "q", Exchange: "x", BindingKey: "#", Prefetch: 1})

	var refusal *amqp.Error
	require.ErrorAs(t, err, &refusal)
	assert.Equal(t, amqp.PreconditionFailed, refusal.Code)
	assert.NoError(t, ctx.Err(), "RedialConsumer waited for its context")
	srv.waitUntilEnded(t)
}

// The broker closes the channel over a publish and keeps the connection.
func TestHealthReportsAClosedChannel(t *testing.T) {
	srv := newStallServer(t, stallSpec{held: -1})
	c, err := Dial(context.Background(), srv.config())
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	require.NoError(t, c.Health())

	require.NoError(t, c.Publish(context.Background(), broker.Envelope{Exchange: "missing"}))

	assert.Eventually(t, func() bool { return c.Health() != nil }, 5*time.Second, 5*time.Millisecond)
	assert.False(t, c.sess.conn.(*amqp.Connection).IsClosed())
}

func TestHealthFollowsConnectionBlocked(t *testing.T) {
	srv := newStallServer(t, stallSpec{held: -1, blocked: true})
	c, err := Dial(context.Background(), srv.config())
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	require.NoError(t, c.Health())

	require.NoError(t, c.Publish(context.Background(), broker.Envelope{Exchange: "ex"}))

	require.Eventually(t, func() bool { return c.Health() != nil }, 5*time.Second, 5*time.Millisecond)
	assert.ErrorContains(t, c.Health(), "blocks publishers")
}

// The context ends while the TCP connection is opening. The connection that
// arrives afterwards is closed without a handshake.
func TestCancelDuringTheTCPConnect(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	clientEnd, brokerEnd := net.Pipe()
	defer brokerEnd.Close()
	require.NoError(t, brokerEnd.SetDeadline(time.Now().Add(10*time.Second)))
	dialing := make(chan struct{})
	netDial := func(string, string) (net.Conn, error) {
		close(dialing)
		cancel()
		time.Sleep(50 * time.Millisecond)
		return clientEnd, nil
	}
	done := make(chan error, 1)
	go func() {
		_, err := dialWith(ctx, Config{Host: "localhost", Port: 5673}, netDial)
		done <- err
	}()
	<-dialing

	assertUnblocked(t, done, cancel, func() { _ = brokerEnd.Close() })

	_, err := brokerEnd.Read(make([]byte, 1))
	assert.ErrorIs(t, err, io.EOF)
}

// Closing the raw connection takes 100 ms. stop returns only after that.
func TestWatchStopWaitsForTheAbort(t *testing.T) {
	raw := &fakeRawConn{delay: 100 * time.Millisecond}
	c := &Client{link: link{raw: raw}}
	ctx, cancel := context.WithCancel(context.Background())
	stop := c.watch(ctx)

	cancel()
	stop()

	assert.Equal(t, int32(1), raw.closes.Load(), "stop returned before abort had closed the connection")
}

// connection.close is never answered. The broker stays silent, or keeps
// sending heartbeats. In both cases Close has to give up on its own.
func TestCloseGivesUpAfterTheTimeout(t *testing.T) {
	cases := []struct {
		name  string
		beats bool
	}{
		{"silent", false},
		{"with_heartbeats", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			srv := newStallServer(t, stallSpec{at: connectionClose, beats: tc.beats})
			c, err := Dial(context.Background(), srv.config())
			require.NoError(t, err)
			done := make(chan error, 1)
			started := time.Now()
			go func() { done <- c.Close() }()
			limit := time.NewTimer(8 * time.Second)
			defer limit.Stop()
			srv.waitUntilHeld(t)

			var closeErr error
			select {
			case closeErr = <-done:
			case <-limit.C:
				srv.release()
				select {
				case <-done:
				case <-time.After(5 * time.Second):
				}
				t.Fatal("Close is still blocked 8 s after the call")
			}
			took := time.Since(started)
			assert.ErrorContains(t, closeErr, "did not confirm the close within 2s")
			assert.GreaterOrEqual(t, took, closeTimeout)
			assert.Less(t, took, closeTimeout+time.Second, "time from the call to the return")
		})
	}
}
