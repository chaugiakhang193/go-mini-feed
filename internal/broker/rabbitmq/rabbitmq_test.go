package rabbitmq

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/chaugiakhang193/go-mini-feed/internal/broker"
)

type declareCall struct {
	name, kind                            string
	durable, autoDelete, internal, noWait bool
	args                                  amqp.Table
}

type publishCall struct {
	exchange, key        string
	mandatory, immediate bool
	msg                  amqp.Publishing
}

// fakeChannel records the calls a Client makes on its channel.
type fakeChannel struct {
	declares   []declareCall
	publishes  []publishCall
	declareErr error
	publishErr error
	// onPublish runs after a publish is recorded, before the error is returned.
	onPublish func()
}

func (f *fakeChannel) ExchangeDeclare(name, kind string, durable, autoDelete, internal, noWait bool, args amqp.Table) error {
	f.declares = append(f.declares, declareCall{name, kind, durable, autoDelete, internal, noWait, args})
	return f.declareErr
}

func (f *fakeChannel) PublishWithContext(_ context.Context, exchange, key string, mandatory, immediate bool, msg amqp.Publishing) error {
	f.publishes = append(f.publishes, publishCall{exchange, key, mandatory, immediate, msg})
	if f.onPublish != nil {
		f.onPublish()
	}
	return f.publishErr
}

// fakeConn counts the Close calls and returns err from each.
type fakeConn struct {
	closes int
	err    error
}

func (f *fakeConn) Close() error {
	f.closes++
	return f.err
}

// fakeRawConn is the TCP connection of a session. Close sleeps for delay and
// counts the call.
type fakeRawConn struct {
	net.Conn
	delay  time.Duration
	closes atomic.Int32
}

func (f *fakeRawConn) Close() error {
	time.Sleep(f.delay)
	f.closes.Add(1)
	return nil
}

func clientOn(ch *fakeChannel, conn *fakeConn) *Client {
	return &Client{sess: &session{conn: conn, ch: ch}}
}

func TestDeclareExchangeIsADurableTopic(t *testing.T) {
	ch := &fakeChannel{}
	c := clientOn(ch, &fakeConn{})

	require.NoError(t, c.DeclareExchange(context.Background(), "demo_all_raw"))

	want := declareCall{name: "demo_all_raw", kind: "topic", durable: true}
	assert.Equal(t, []declareCall{want}, ch.declares)
}

func TestDeclareExchangeReturnsTheBrokerError(t *testing.T) {
	boom := &amqp.Error{Code: amqp.PreconditionFailed, Server: true}
	c := clientOn(&fakeChannel{declareErr: boom}, &fakeConn{})

	err := c.DeclareExchange(context.Background(), "demo_all_raw")

	assert.ErrorIs(t, err, boom)
	assert.Empty(t, c.exchanges, "a failed declaration is not remembered")
}

func TestDeclareExchangeRemembersEachNameOnce(t *testing.T) {
	c := clientOn(&fakeChannel{}, &fakeConn{})

	for _, name := range []string{"a", "b", "a"} {
		require.NoError(t, c.DeclareExchange(context.Background(), name))
	}

	assert.Equal(t, []string{"a", "b"}, c.exchanges)
}

func TestPublishSendsTheBodyUnchanged(t *testing.T) {
	ch := &fakeChannel{}
	c := clientOn(ch, &fakeConn{})
	body := []byte("8=FIX.4.4\x0135=0\x01\nend")

	err := c.Publish(context.Background(), broker.Envelope{Exchange: "demo_all_raw", RoutingKey: "all", Body: body})

	require.NoError(t, err)
	require.Len(t, ch.publishes, 1)
	got := ch.publishes[0]
	assert.Equal(t, "demo_all_raw", got.exchange)
	assert.Equal(t, "all", got.key)
	assert.False(t, got.mandatory)
	assert.False(t, got.immediate)
	assert.Equal(t, body, got.msg.Body)
	assert.Zero(t, got.msg.DeliveryMode, "messages are transient")
	assert.Empty(t, got.msg.ContentType)
}

func TestCloseTreatsAClosedConnectionAsClosed(t *testing.T) {
	assert.NoError(t, clientOn(&fakeChannel{}, &fakeConn{err: amqp.ErrClosed}).Close())

	other := errors.New("socket reset")
	assert.ErrorIs(t, clientOn(&fakeChannel{}, &fakeConn{err: other}).Close(), other)
}

// A cancelled context closes the TCP connection, and the library shuts the
// connection down on a goroutine of its own. A Close that runs before that
// goroutine writes connection.close to the closed socket.
func TestCloseTreatsAConnectionCutByTheContextAsClosed(t *testing.T) {
	cut := &net.OpError{Op: "write", Net: "tcp", Err: net.ErrClosed}

	assert.NoError(t, clientOn(&fakeChannel{}, &fakeConn{err: cut}).Close())
}

func TestCloseTwiceClosesTheConnectionOnce(t *testing.T) {
	conn := &fakeConn{}
	c := clientOn(&fakeChannel{}, conn)

	assert.NoError(t, c.Close())
	assert.NoError(t, c.Close())

	assert.Equal(t, 1, conn.closes)
}

func TestUseAfterCloseReportsAClosedConnection(t *testing.T) {
	c := clientOn(&fakeChannel{}, &fakeConn{})
	require.NoError(t, c.Close())

	assert.ErrorIs(t, c.Publish(context.Background(), broker.Envelope{}), amqp.ErrClosed)
	assert.ErrorIs(t, c.DeclareExchange(context.Background(), "x"), amqp.ErrClosed)
}

func TestBuildURL(t *testing.T) {
	cfg := Config{Host: "localhost", Port: 5673, User: "lab", Password: "lab", VHost: "/lab"}

	uri, err := buildURL(cfg)

	require.NoError(t, err)
	assert.Equal(t, "amqp://lab:lab@localhost:5673/%2Flab", uri)
}

func TestBuildURLErrorHidesThePassword(t *testing.T) {
	cfg := Config{Host: "bad host", Port: 5673, User: "lab", Password: "s3cr3t-value", VHost: "/lab"}

	_, err := buildURL(cfg)

	require.Error(t, err)
	assert.NotContains(t, err.Error(), "s3cr3t-value")
	assert.Contains(t, err.Error(), "bad host")
}

func TestConnectionNameIsAdvertisedToTheBroker(t *testing.T) {
	cfg := Config{Name: "feed-gateway"}

	got := cfg.amqpConfig(nil)

	assert.Equal(t, "feed-gateway", got.Properties["connection_name"])
}

func TestDialErrorNamesTheBrokerAndHidesThePassword(t *testing.T) {
	cfg := Config{Host: "localhost", Port: 5673, User: "lab", Password: "s3cr3t-value", VHost: "/lab"}
	refused := func(string, string) (net.Conn, error) { return nil, errors.New("connection refused") }

	_, err := dialWith(context.Background(), cfg, refused)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "dial localhost:5673 vhost /lab")
	assert.Contains(t, err.Error(), "connection refused")
	assert.NotContains(t, err.Error(), "s3cr3t-value")
}

func TestDialStopsWhenTheContextHasEnded(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	dialed := false
	netDial := func(string, string) (net.Conn, error) { dialed = true; return nil, errors.New("unreachable") }

	_, err := dialWith(ctx, Config{Host: "localhost", Port: 5673}, netDial)

	assert.ErrorIs(t, err, context.Canceled)
	assert.False(t, dialed)
}

// fakeDialer hands out the sessions and errors of a script, one per call.
type fakeDialer struct {
	script []dialStep
	calls  int
}

type dialStep struct {
	sess *session
	err  error
}

func (d *fakeDialer) dial(context.Context) (*session, error) {
	if d.calls >= len(d.script) {
		d.calls++
		return nil, errors.New("dial script is used up")
	}
	step := d.script[d.calls]
	d.calls++
	return step.sess, step.err
}

// fakeWait records the waits and never sleeps. It returns context.Canceled
// from the cancelAt-th wait on, and always after 50 waits so that a broken
// loop ends the test.
type fakeWait struct {
	waits    []time.Duration
	cancelAt int
}

func (w *fakeWait) wait(_ context.Context, d time.Duration) error {
	w.waits = append(w.waits, d)
	if len(w.waits) > 50 || (w.cancelAt > 0 && len(w.waits) >= w.cancelAt) {
		return context.Canceled
	}
	return nil
}

// fakeSession is a session together with the fakes behind it.
type fakeSession struct {
	*session
	ch   *fakeChannel
	conn *fakeConn
}

func newSession() fakeSession {
	ch, conn := &fakeChannel{}, &fakeConn{}
	return fakeSession{session: &session{conn: conn, ch: ch}, ch: ch, conn: conn}
}

// clientWith returns a client that already holds first and reconnects through
// d and w.
func clientWith(first fakeSession, d *fakeDialer, w *fakeWait) *Client {
	return &Client{dial: d.dial, wait: w.wait, sess: first.session}
}

var testEnvelope = broker.Envelope{Exchange: "a", RoutingKey: "k", Body: []byte("m1")}

func ms(n int) time.Duration { return time.Duration(n) * time.Millisecond }

func TestPublishReconnectsAndResends(t *testing.T) {
	first, second := newSession(), newSession()
	first.ch.publishErr = amqp.ErrClosed
	d := &fakeDialer{script: []dialStep{{sess: second.session}}}
	w := &fakeWait{}
	c := clientWith(first, d, w)
	// Declared as b then a. The order on the new session must not be the sorted one.
	require.NoError(t, c.DeclareExchange(context.Background(), "b"))
	require.NoError(t, c.DeclareExchange(context.Background(), "a"))

	err := c.Publish(context.Background(), testEnvelope)

	require.NoError(t, err)
	assert.Equal(t, 1, first.conn.closes, "the old connection is closed")
	assert.Equal(t, []time.Duration{ms(200)}, w.waits)
	require.Len(t, second.ch.publishes, 1, "the same envelope is sent on the new session")
	assert.Equal(t, publishCall{exchange: "a", key: "k", msg: amqp.Publishing{Body: []byte("m1")}}, second.ch.publishes[0])
	require.Len(t, second.ch.declares, 2)
	assert.Equal(t, "b", second.ch.declares[0].name)
	assert.Equal(t, "a", second.ch.declares[1].name)
	assert.Equal(t, 0, second.conn.closes)
}

func TestPublishReconnectsAndResendsAfterAClosedRedeclaration(t *testing.T) {
	first, closed, ready := newSession(), newSession(), newSession()
	first.ch.publishErr = amqp.ErrClosed
	closed.ch.declareErr = amqp.ErrClosed
	d := &fakeDialer{script: []dialStep{{sess: closed.session}, {sess: ready.session}}}
	w := &fakeWait{}
	c := clientWith(first, d, w)
	require.NoError(t, c.DeclareExchange(context.Background(), "a"))

	require.NoError(t, c.Publish(context.Background(), testEnvelope))
	assert.Equal(t, []time.Duration{ms(200), ms(400)}, w.waits)
	assert.Equal(t, 1, closed.conn.closes)
	assert.Len(t, ready.ch.publishes, 1)
}

func TestPublishGivesUpWhenTheBrokerRefusesTheRedeclaration(t *testing.T) {
	first, refused := newSession(), newSession()
	denied := &amqp.Error{Code: amqp.PreconditionFailed, Server: true}
	first.ch.publishErr = amqp.ErrClosed
	refused.ch.declareErr = denied
	d := &fakeDialer{script: []dialStep{{sess: refused.session}}}
	w := &fakeWait{}
	c := clientWith(first, d, w)
	require.NoError(t, c.DeclareExchange(context.Background(), "a"))

	err := c.Publish(context.Background(), testEnvelope)

	assert.ErrorIs(t, err, denied)
	assert.Equal(t, 1, d.calls)
	assert.Equal(t, []time.Duration{ms(200)}, w.waits)
	assert.Equal(t, 1, refused.conn.closes)
}

func TestDeclareExchangeGivesUpWhenTheBrokerRefusesTheRedeclaration(t *testing.T) {
	first, refused := newSession(), newSession()
	denied := &amqp.Error{Code: amqp.PreconditionFailed, Server: true}
	refused.ch.declareErr = denied
	d := &fakeDialer{script: []dialStep{{sess: refused.session}}}
	w := &fakeWait{}
	c := clientWith(first, d, w)
	require.NoError(t, c.DeclareExchange(context.Background(), "a"))
	first.ch.declareErr = amqp.ErrClosed

	err := c.DeclareExchange(context.Background(), "b")

	assert.ErrorIs(t, err, denied)
	assert.Equal(t, 1, d.calls)
	assert.Equal(t, []time.Duration{ms(200)}, w.waits)
	assert.Equal(t, 1, refused.conn.closes)
}

func TestReconnectGivesUpOnRefusedCredentials(t *testing.T) {
	first := newSession()
	first.ch.publishErr = amqp.ErrClosed
	denied := &amqp.Error{Code: amqp.AccessRefused, Reason: "ACCESS_REFUSED - Login was refused", Server: true}
	// open wraps the connection.close of the broker.
	d := &fakeDialer{script: []dialStep{{err: fmt.Errorf("dial localhost:5673: %w", denied)}}}
	w := &fakeWait{}
	c := clientWith(first, d, w)

	err := c.Publish(context.Background(), testEnvelope)

	assert.ErrorIs(t, err, denied)
	assert.Equal(t, 1, d.calls)
	assert.Equal(t, []time.Duration{ms(200)}, w.waits)
}

func TestRefusedTellsWhichCodesARetryCannotClear(t *testing.T) {
	for code, want := range map[int]bool{
		amqp.AccessRefused:      true,
		amqp.NotFound:           true,
		amqp.PreconditionFailed: true,
		amqp.NotAllowed:         true,
		amqp.ConnectionForced:   false,
		amqp.ResourceLocked:     false,
		amqp.InternalError:      false,
	} {
		assert.Equal(t, want, refused(&amqp.Error{Code: code, Server: true}), "code %d", code)
	}
	for _, err := range []error{amqp.ErrCredentials, amqp.ErrVhost} {
		assert.False(t, refused(err), "%v can mean a lost connection", err)
	}
	assert.True(t, refused(fmt.Errorf("dial localhost:5673: %w", amqp.ErrSASL)), "the broker offers no PLAIN")
	assert.False(t, refused(errors.New("connection refused")), "no AMQP error")
}

func TestPublishReconnectsAfterAnyPublishError(t *testing.T) {
	first, second := newSession(), newSession()
	first.ch.publishErr = errors.New("channel closed by the broker")
	d := &fakeDialer{script: []dialStep{{sess: second.session}}}
	c := clientWith(first, d, &fakeWait{})

	require.NoError(t, c.Publish(context.Background(), testEnvelope))

	assert.Len(t, second.ch.publishes, 1)
}

func TestBackoffDoublesUpToTheCap(t *testing.T) {
	first, second := newSession(), newSession()
	first.ch.publishErr = amqp.ErrClosed
	refused := dialStep{err: errors.New("connection refused")}
	d := &fakeDialer{script: []dialStep{refused, refused, refused, refused, refused, refused, refused, {sess: second.session}}}
	w := &fakeWait{}
	c := clientWith(first, d, w)

	require.NoError(t, c.Publish(context.Background(), testEnvelope))

	want := []time.Duration{ms(200), ms(400), ms(800), ms(1600), ms(3200), ms(5000), ms(5000), ms(5000)}
	assert.Equal(t, want, w.waits)
	assert.Equal(t, 8, d.calls)
}

func TestBackoffStartsOverForTheNextOutage(t *testing.T) {
	first, second, third := newSession(), newSession(), newSession()
	first.ch.publishErr = amqp.ErrClosed
	refused := dialStep{err: errors.New("connection refused")}
	d := &fakeDialer{script: []dialStep{refused, {sess: second.session}, refused, {sess: third.session}}}
	w := &fakeWait{}
	c := clientWith(first, d, w)

	require.NoError(t, c.Publish(context.Background(), testEnvelope))
	second.ch.publishErr = amqp.ErrClosed
	require.NoError(t, c.Publish(context.Background(), testEnvelope))

	assert.Equal(t, []time.Duration{ms(200), ms(400), ms(200), ms(400)}, w.waits)
	assert.Len(t, third.ch.publishes, 1)
}

func TestRedeclareFailureClosesTheNewConnection(t *testing.T) {
	first, broken, good := newSession(), newSession(), newSession()
	first.ch.publishErr = amqp.ErrClosed
	broken.ch.declareErr = errors.New("declare refused")
	d := &fakeDialer{script: []dialStep{{sess: broken.session}, {sess: good.session}}}
	c := clientWith(first, d, &fakeWait{})
	require.NoError(t, c.DeclareExchange(context.Background(), "a"))

	require.NoError(t, c.Publish(context.Background(), testEnvelope))

	assert.Equal(t, 1, broken.conn.closes, "the connection whose redeclaration failed is closed")
	assert.Empty(t, broken.ch.publishes)
	assert.Len(t, good.ch.publishes, 1)
	assert.Equal(t, 0, good.conn.closes)
}

func TestPublishStopsWhenTheContextEnds(t *testing.T) {
	first := newSession()
	first.ch.publishErr = amqp.ErrClosed
	refused := dialStep{err: errors.New("connection refused")}
	d := &fakeDialer{script: []dialStep{refused, refused, refused, refused}}
	w := &fakeWait{cancelAt: 3}
	c := clientWith(first, d, w)

	err := c.Publish(context.Background(), testEnvelope)

	assert.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, 2, d.calls)
}

func TestPublishDoesNotReconnectAfterCancel(t *testing.T) {
	first := newSession()
	first.ch.publishErr = errors.New("write failed")
	d := &fakeDialer{}
	w := &fakeWait{}
	c := clientWith(first, d, w)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// The context ends during the failed publish, after the first check of
	// the context in Publish.
	first.ch.onPublish = cancel

	err := c.Publish(ctx, testEnvelope)

	assert.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, 0, d.calls)
	assert.Empty(t, w.waits)
	assert.Equal(t, 0, first.conn.closes)
}

func TestPublishWithAnEndedContextKeepsTheConnection(t *testing.T) {
	ch := &fakeChannel{}
	raw := &fakeRawConn{}
	c := clientOn(ch, &fakeConn{})
	c.raw = raw
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	// Publish has returned, and with it the stop of its watch. An abort would be counted by now.
	err := c.Publish(ctx, testEnvelope)

	require.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, int32(0), raw.closes.Load(), "the connection stays open")
	assert.Empty(t, ch.publishes)
}

func TestHealthReportsAnOutageAfterACancelledReconnect(t *testing.T) {
	first := newSession()
	c := clientWith(first, &fakeDialer{}, &fakeWait{cancelAt: 1})
	c.use(first.session)
	require.NoError(t, c.Health())
	first.ch.publishErr = amqp.ErrClosed

	require.ErrorIs(t, c.Publish(context.Background(), testEnvelope), context.Canceled)

	assert.Error(t, c.Health())
}

func TestPublishReconnectsAgainAfterACancelledReconnect(t *testing.T) {
	first, second := newSession(), newSession()
	first.ch.publishErr = amqp.ErrClosed
	refused := dialStep{err: errors.New("connection refused")}
	d := &fakeDialer{script: []dialStep{refused, {sess: second.session}}}
	w := &fakeWait{cancelAt: 2}
	c := clientWith(first, d, w)
	require.ErrorIs(t, c.Publish(context.Background(), testEnvelope), context.Canceled)
	w.cancelAt = 0

	err := c.Publish(context.Background(), testEnvelope)

	require.NoError(t, err)
	assert.Len(t, second.ch.publishes, 1)
}

func TestDeclareExchangeReconnectsWhenTheConnectionIsClosed(t *testing.T) {
	first, second := newSession(), newSession()
	first.ch.declareErr = amqp.ErrClosed
	d := &fakeDialer{script: []dialStep{{sess: second.session}}}
	c := clientWith(first, d, &fakeWait{})

	err := c.DeclareExchange(context.Background(), "a")

	require.NoError(t, err)
	assert.Equal(t, 1, d.calls)
	assert.Equal(t, 1, first.conn.closes, "the dead connection is closed")
	assert.Equal(t, []string{"a"}, c.exchanges)
	require.Len(t, second.ch.declares, 1)
	assert.Equal(t, "a", second.ch.declares[0].name)
	assert.Equal(t, 0, second.conn.closes)
}

func TestDeclareExchangeDoesNotReconnectOnARefusal(t *testing.T) {
	first := newSession()
	refusal := &amqp.Error{Code: amqp.PreconditionFailed, Reason: "PRECONDITION_FAILED - inequivalent arg 'type'", Server: true}
	first.ch.declareErr = refusal
	d := &fakeDialer{}
	w := &fakeWait{}
	c := clientWith(first, d, w)

	err := c.DeclareExchange(context.Background(), "a")

	assert.ErrorIs(t, err, refusal)
	assert.Equal(t, 0, d.calls)
	assert.Empty(t, w.waits)
	assert.Equal(t, 0, first.conn.closes)
	assert.Empty(t, c.exchanges)
}

func TestDeclareExchangeReconnectsAfterACancelledReconnect(t *testing.T) {
	first, second := newSession(), newSession()
	first.ch.publishErr = amqp.ErrClosed
	d := &fakeDialer{script: []dialStep{{sess: second.session}}}
	w := &fakeWait{cancelAt: 1}
	c := clientWith(first, d, w)
	require.ErrorIs(t, c.Publish(context.Background(), testEnvelope), context.Canceled)
	w.cancelAt = 0

	err := c.DeclareExchange(context.Background(), "a")

	require.NoError(t, err)
	assert.Equal(t, 1, d.calls)
	assert.Len(t, second.ch.declares, 1)
}

func TestDeclareExchangeAfterCloseDoesNotReconnect(t *testing.T) {
	d := &fakeDialer{}
	c := clientWith(newSession(), d, &fakeWait{})
	require.NoError(t, c.Close())

	err := c.DeclareExchange(context.Background(), "a")

	assert.ErrorIs(t, err, amqp.ErrClosed)
	assert.Equal(t, 0, d.calls)
}

func TestPublishAfterCloseDoesNotReconnect(t *testing.T) {
	first := newSession()
	d := &fakeDialer{}
	c := clientWith(first, d, &fakeWait{})
	require.NoError(t, c.Close())

	err := c.Publish(context.Background(), testEnvelope)

	assert.ErrorIs(t, err, amqp.ErrClosed)
	assert.Equal(t, 0, d.calls)
}

func TestReconnectLogsOncePerOutage(t *testing.T) {
	var out bytes.Buffer
	log.SetOutput(&out)
	t.Cleanup(func() { log.SetOutput(os.Stderr) })
	first, second := newSession(), newSession()
	first.ch.publishErr = amqp.ErrClosed
	refused := dialStep{err: errors.New("connection refused")}
	d := &fakeDialer{script: []dialStep{refused, refused, {sess: second.session}}}
	c := clientWith(first, d, &fakeWait{})
	c.vhost = "/lab"

	require.NoError(t, c.Publish(context.Background(), testEnvelope))

	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	require.Len(t, lines, 2, "one line when the outage starts and one when it ends")
	assert.Contains(t, lines[0], "WARN op=publish_failed exchange=a err=")
	assert.Contains(t, lines[1], "op=broker_reconnected attempts=3 outage_ms=")
	assert.True(t, strings.HasSuffix(lines[1], " vhost=/lab"), lines[1])
}

func TestSleepWaitsForTheDuration(t *testing.T) {
	start := time.Now()

	err := sleep(context.Background(), 30*time.Millisecond)

	assert.NoError(t, err)
	assert.GreaterOrEqual(t, time.Since(start), 30*time.Millisecond)
}

func TestSleepReturnsWhenTheContextEnds(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	start := time.Now()

	err := sleep(ctx, 2*time.Second)

	assert.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Less(t, time.Since(start), time.Second)
}
