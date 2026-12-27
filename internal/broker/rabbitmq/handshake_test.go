package rabbitmq

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// methodBytes is the frame writeMethod sends.
func methodBytes(channel uint16, m method, args []byte) []byte {
	var out sync.Mutex
	var buf bytes.Buffer
	writeMethod(&out, &buf, channel, m, args)
	return buf.Bytes()
}

// closeBytes is a connection.close frame. The method it blames is 0.0.
func closeBytes(code uint16, text string) []byte {
	args := append(binary.BigEndian.AppendUint16(nil, code), shortstr(text)...)
	return methodBytes(0, connectionClose, append(args, 0, 0, 0, 0))
}

var heartbeat = []byte{8, 0, 0, 0, 0, 0, 0, frameEnd}

// byteConn returns one byte from every Read.
type byteConn struct{ net.Conn }

func (c byteConn) Read(p []byte) (int, error) { return c.Conn.Read(p[:min(1, len(p))]) }

func dialByteConn(network, addr string) (net.Conn, error) {
	conn, err := net.Dial(network, addr)
	if err != nil {
		return nil, err
	}
	return byteConn{conn}, nil
}

// lostClient is a client of srv whose first connection is gone. The next
// Publish opens the connections 1, 2 and so on, without waiting in between.
func lostClient(t *testing.T, srv *stallServer, netDial func(network, addr string) (net.Conn, error)) (*Client, *fakeWait) {
	t.Helper()
	c, err := dialWith(context.Background(), srv.config(), netDial)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	w := &fakeWait{}
	c.wait = w.wait
	c.dropSession()
	return c, w
}

// The network breaks the first reconnection. The broker has refused nothing.
func TestReconnectGoesOnAfterACutHandshake(t *testing.T) {
	for name, at := range map[string]method{"start_ok": startOk, "tune_ok": tuneOk, "connection_open": connectionOpen} {
		t.Run(name, func(t *testing.T) {
			srv := newStallServer(t, stallSpec{held: -1, end: func(n int, m method) ([]byte, bool) {
				return nil, n == 1 && m == at
			}})
			c, w := lostClient(t, srv, net.Dial)

			require.NoError(t, c.Publish(context.Background(), testEnvelope))

			assert.Equal(t, []time.Duration{ms(200), ms(400)}, w.waits)
		})
	}
}

// The broker takes connection.start-ok and says nothing until the deadline of
// the handshake.
func TestReconnectGoesOnAfterASilentHandshake(t *testing.T) {
	srv := newStallServer(t, stallSpec{held: 1, at: startOk})
	dials := 0
	c, w := lostClient(t, srv, func(network, addr string) (net.Conn, error) {
		timeout := dialTimeout
		if dials++; dials == 2 {
			timeout = 100 * time.Millisecond
		}
		return dialWithin(context.Background(), network, addr, timeout)
	})

	require.NoError(t, c.Publish(context.Background(), testEnvelope))

	assert.Equal(t, []time.Duration{ms(200), ms(400)}, w.waits)
}

// A node that shuts down closes the connections with 320.
func TestReconnectGoesOnAfterAForcedClose(t *testing.T) {
	srv := newStallServer(t, stallSpec{held: -1, end: func(n int, m method) ([]byte, bool) {
		return closeBytes(amqp.ConnectionForced, "CONNECTION_FORCED - broker shutdown"), n == 1 && m == connectionOpen
	}})
	c, w := lostClient(t, srv, net.Dial)

	require.NoError(t, c.Publish(context.Background(), testEnvelope))

	assert.Equal(t, []time.Duration{ms(200), ms(400)}, w.waits)
}

func TestReconnectGivesUpWhenTheBrokerRefusesTheHandshake(t *testing.T) {
	refusals := []struct {
		name string
		at   method
		code int
		text string
	}{
		{"password", startOk, amqp.AccessRefused, "ACCESS_REFUSED - Login was refused"},
		{"vhost", connectionOpen, amqp.NotAllowed, "NOT_ALLOWED - vhost /lab not found"},
	}
	dials := map[string]func(network, addr string) (net.Conn, error){"whole_frames": net.Dial, "byte_by_byte": dialByteConn}
	for _, tc := range refusals {
		for name, netDial := range dials {
			t.Run(tc.name+"/"+name, func(t *testing.T) {
				srv := newStallServer(t, stallSpec{held: -1, end: func(n int, m method) ([]byte, bool) {
					// One Read may return both frames.
					return append(bytes.Clone(heartbeat), closeBytes(uint16(tc.code), tc.text)...), n > 0 && m == tc.at
				}})
				c, w := lostClient(t, srv, netDial)

				err := c.Publish(context.Background(), testEnvelope)

				var refusal *amqp.Error
				require.ErrorAs(t, err, &refusal)
				assert.Equal(t, tc.code, refusal.Code)
				assert.ErrorContains(t, err, tc.text)
				assert.Equal(t, []time.Duration{ms(200)}, w.waits)
			})
		}
	}
}

// The broker has answered with the mechanisms it takes, and PLAIN is not one of
// them.
func TestReconnectGivesUpWithoutASharedMechanism(t *testing.T) {
	srv := newStallServer(t, stallSpec{held: -1, noPlain: true})
	c, w := lostClient(t, srv, net.Dial)

	err := c.Publish(context.Background(), testEnvelope)

	assert.ErrorIs(t, err, amqp.ErrSASL)
	assert.Equal(t, []time.Duration{ms(200)}, w.waits)
}

func TestDialSaysHowTheHandshakeEnded(t *testing.T) {
	cases := []struct {
		name string
		at   method
		last []byte
		want string
	}{
		{"cut_after_start_ok", startOk, nil, "the broker sent no connection.tune: EOF"},
		{"cut_after_open", connectionOpen, nil, "the broker sent no connection.open-ok: EOF"},
		{"refused", startOk, closeBytes(403, "ACCESS_REFUSED - Login was refused"), `Exception (403) Reason: "ACCESS_REFUSED - Login was refused"`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := newStallServer(t, stallSpec{held: -1, end: func(_ int, m method) ([]byte, bool) { return tc.last, m == tc.at }})
			cfg := srv.config()
			cfg.Password = "s3cr3t-value"

			_, err := Dial(context.Background(), cfg)

			assert.ErrorContains(t, err, "vhost /lab: "+tc.want)
			assert.NotContains(t, err.Error(), "s3cr3t-value")
		})
	}
}

// writeLog keeps what the client writes.
type writeLog struct {
	net.Conn
	mu  sync.Mutex
	out []byte
}

func (c *writeLog) Write(p []byte) (int, error) {
	c.mu.Lock()
	c.out = append(c.out, p...)
	c.mu.Unlock()
	return c.Conn.Write(p)
}

// The library has to set the capabilities before it asks for the response and
// encode them afterwards. In another order the broker would not see
// authentication_failure_close, and a wrong password would look like a cut
// connection.
func TestStartOkDeclaresAuthenticationFailureClose(t *testing.T) {
	srv := newStallServer(t, stallSpec{held: -1})
	log := &writeLog{}
	cfg := srv.config()
	cfg.User, cfg.Password = "user", "p@ss/word"

	c, err := dialWith(context.Background(), cfg, func(network, addr string) (net.Conn, error) {
		conn, err := net.Dial(network, addr)
		log.Conn = conn
		return log, err
	})

	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	log.mu.Lock()
	defer log.mu.Unlock()
	for _, name := range []string{"authentication_failure_close", "connection.blocked", "consumer_cancel_notify", "basic.nack", "publisher_confirms"} {
		assert.True(t, bytes.Contains(log.out, append(shortstr(name), 't', 1)), "capability %s", name)
	}
	login := append(shortstr("PLAIN"), longstr("\x00user\x00p@ss/word")...)
	assert.True(t, bytes.Contains(log.out, login), "mechanism and response")
}

// The library returns ErrSASL and leaves the connection open.
func TestDialClosesTheConnectionWithoutASharedMechanism(t *testing.T) {
	clientEnd, brokerEnd := net.Pipe()
	defer brokerEnd.Close()
	require.NoError(t, brokerEnd.SetDeadline(time.Now().Add(5*time.Second)))
	ended := make(chan error, 1)
	go func() {
		if _, err := io.ReadFull(brokerEnd, make([]byte, 8)); err != nil { // the protocol header
			ended <- err
			return
		}
		start := append([]byte{0, 9, 0, 0, 0, 0}, longstr("EXTERNAL")...)
		_, _ = brokerEnd.Write(methodBytes(0, method{10, 10}, append(start, longstr("en_US")...)))
		_, err := brokerEnd.Read(make([]byte, 1))
		ended <- err
	}()

	_, err := dialWith(context.Background(), Config{}, func(string, string) (net.Conn, error) { return clientEnd, nil })

	assert.ErrorIs(t, err, amqp.ErrSASL)
	assert.ErrorIs(t, <-ended, io.EOF)
}

// The library reports a method it does not expect as ErrCredentials or ErrVhost
// and leaves the connection open.
func TestDialClosesTheConnectionAfterAnUnexpectedMethod(t *testing.T) {
	for at, missing := range map[method]string{startOk: "connection.tune", connectionOpen: "connection.open-ok"} {
		secure := methodBytes(0, method{10, 20}, longstr("challenge"))
		srv := newStallServer(t, stallSpec{held: -1, end: func(_ int, m method) ([]byte, bool) { return secure, m == at }})
		var raw net.Conn

		_, err := dialWith(context.Background(), srv.config(), func(network, addr string) (net.Conn, error) {
			conn, err := net.Dial(network, addr)
			raw = conn
			return conn, err
		})

		require.Error(t, err)
		assert.False(t, refused(err))
		assert.True(t, strings.HasSuffix(err.Error(), "the broker sent no "+missing), err.Error())
		assert.ErrorIs(t, raw.SetDeadline(time.Time{}), net.ErrClosed)
	}
}

// chunkConn returns one chunk from every Read and io.EOF after the last.
type chunkConn struct {
	net.Conn
	chunks [][]byte
}

func (c *chunkConn) Read(p []byte) (int, error) {
	if len(c.chunks) == 0 {
		return 0, io.EOF
	}
	n := copy(p, c.chunks[0])
	c.chunks = c.chunks[1:]
	return n, nil
}

// readAll reads h to its end and returns what came out. frame never holds more
// than one frame.
func readAll(t *testing.T, h *handshake) []byte {
	t.Helper()
	var got []byte
	p := make([]byte, 64<<10)
	for {
		n, err := h.Read(p)
		got = append(got, p[:n]...)
		require.LessOrEqual(t, len(h.frame), maxHandshakeFrame)
		if errors.Is(err, io.EOF) {
			return got
		}
		require.NoError(t, err)
	}
}

func TestHandshakeFindsTheCloseOfTheBroker(t *testing.T) {
	closed := closeBytes(403, "refused")
	join := func(frames ...[]byte) []byte { return bytes.Join(frames, nil) }
	largest := methodBytes(0, method{10, 10}, make([]byte, maxHandshakeFrame-8-4))
	tooLarge := methodBytes(0, method{10, 10}, make([]byte, maxHandshakeFrame-8-4+1))
	badEnd := bytes.Clone(closed)
	badEnd[len(badEnd)-1] = 0
	shortText := methodBytes(0, connectionClose, []byte{0x01, 0x93, 200, 'x'})
	cases := []struct {
		name  string
		bytes []byte
		found bool
	}{
		{"alone", closed, true},
		{"after_other_frames", join(largest, heartbeat, methodBytes(0, method{10, 30}, make([]byte, 8)), closed), true},
		{"incomplete", closed[:len(closed)-1], false},
		{"after_open_ok", join(methodBytes(0, method{10, 41}, shortstr("")), closed), false},
		{"after_a_frame_that_is_too_large", join(tooLarge, closed), false},
		{"size_of_64_KiB", join([]byte{1, 0, 0, 0, 1, 0, 0}, make([]byte, 5000), closed), false},
		{"after_a_wrong_end_octet", join(badEnd, closed), false},
		{"size_of_4_GiB", join([]byte{1, 0, 0, 0xFF, 0xFF, 0xFF, 0xFF}, closed), false},
		{"without_the_end_octet", badEnd, false},
		{"text_longer_than_the_frame", shortText, false},
		{"no_arguments", methodBytes(0, connectionClose, nil), false},
		{"in_a_body_frame", append([]byte{3}, closed[1:]...), false},
		{"on_another_channel", methodBytes(1, connectionClose, closed[11:len(closed)-1]), false},
		{"in_another_class", methodBytes(0, method{20, 50}, closed[11:len(closed)-1]), false},
		{"method_frame_without_a_method", join([]byte{1, 0, 0, 0, 0, 0, 2, 0, 10, frameEnd}, closed), true},
		{"no_AMQP", []byte("HTTP/1.1 400 Bad Request\r\n\r\n"), false},
	}
	for _, tc := range cases {
		for _, size := range []int{1, 7, 11, len(tc.bytes)} {
			conn := &chunkConn{}
			for rest := tc.bytes; len(rest) > 0; rest = rest[min(size, len(rest)):] {
				conn.chunks = append(conn.chunks, rest[:min(size, len(rest))])
			}
			h := &handshake{Conn: conn}

			got := readAll(t, h)

			assert.Equal(t, tc.bytes, got, "%s in chunks of %d: the bytes change", tc.name, size)
			if !tc.found {
				assert.Nil(t, h.closed, "%s in chunks of %d", tc.name, size)
				continue
			}
			assert.Equal(t, &amqp.Error{Code: 403, Reason: "refused", Server: true}, h.closed, "%s in chunks of %d", tc.name, size)
		}
	}
}

// The deliveries of an open connection are not scanned.
func TestHandshakeEndsWithOpenOk(t *testing.T) {
	openOk := methodBytes(0, method{10, 41}, shortstr(""))
	h := &handshake{Conn: &chunkConn{chunks: [][]byte{openOk[:9], openOk[9:], heartbeat}}}
	p := make([]byte, 1024)

	_, err := h.Read(p)
	require.NoError(t, err)
	assert.False(t, h.over)
	_, err = h.Read(p)
	require.NoError(t, err)
	assert.True(t, h.over)
	assert.Nil(t, h.frame)

	assert.Zero(t, testing.AllocsPerRun(100, func() { _, _ = h.Read(p) }))
	assert.Nil(t, h.frame)
	assert.NoError(t, h.readErr, "the end of an open connection is no failed handshake")
}

func TestHandshakeKeepsTheErrorOfTheRead(t *testing.T) {
	for name, tc := range map[string]struct {
		read, library error
		want          string
	}{
		"tune":     {os.ErrDeadlineExceeded, amqp.ErrCredentials, "the broker sent no connection.tune: i/o timeout"},
		"open_ok":  {io.EOF, amqp.ErrVhost, "the broker sent no connection.open-ok: EOF"},
		"no_error": {nil, amqp.ErrVhost, "the broker sent no connection.open-ok"},
		"closed":   {net.ErrClosed, amqp.ErrCredentials, "the broker sent no connection.tune"},
		"other":    {io.EOF, amqp.ErrCommandInvalid, amqp.ErrCommandInvalid.Error()},
	} {
		t.Run(name, func(t *testing.T) {
			h := &handshake{readErr: tc.read}

			err := h.explain(tc.library)

			assert.EqualError(t, err, tc.want)
			assert.False(t, refused(err))
		})
	}
}
