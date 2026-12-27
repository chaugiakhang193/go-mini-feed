package rabbitmq

import (
	"bytes"
	"context"
	"io"
	"net"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/chaugiakhang193/go-mini-feed/internal/broker"
)

// cutProxy stands between a client and the broker. It closes the first
// connection after arm at the moment the client has sent the method at.
type cutProxy struct {
	ln    net.Listener
	to    string
	at    method
	armed atomic.Bool
	cuts  atomic.Int32
}

// newCutProxy starts a proxy to the broker of cfg and returns it with the
// settings that connect through it.
func newCutProxy(t *testing.T, cfg Config, at method) (*cutProxy, Config) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { ln.Close() })
	p := &cutProxy{ln: ln, to: net.JoinHostPort(cfg.Host, strconv.Itoa(cfg.Port)), at: at}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go p.serve(conn)
		}
	}()
	cfg.Host, cfg.Port = "127.0.0.1", ln.Addr().(*net.TCPAddr).Port
	return p, cfg
}

func (p *cutProxy) arm() { p.armed.Store(true) }

// serve copies both directions until one side closes or the proxy cuts.
func (p *cutProxy) serve(client net.Conn) {
	defer client.Close()
	server, err := net.Dial("tcp", p.to)
	if err != nil {
		return
	}
	defer server.Close()
	go func() {
		defer client.Close()
		_, _ = io.Copy(client, server)
	}()
	if _, err := io.CopyN(server, client, 8); err != nil { // the protocol header
		return
	}
	for {
		var raw bytes.Buffer
		f, err := readFrame(io.TeeReader(client, &raw))
		if err != nil {
			return
		}
		if _, err := server.Write(raw.Bytes()); err != nil {
			return
		}
		if f.method == p.at && p.armed.CompareAndSwap(true, false) {
			p.cuts.Add(1)
			return
		}
	}
}

func TestIntegrationReconnectGoesOnAfterACutHandshake(t *testing.T) {
	cfg := requireBroker(t)
	for name, at := range map[string]method{"start_ok": startOk, "tune_ok": tuneOk, "connection_open": connectionOpen, "channel_open": channelOpen} {
		t.Run("publisher/"+name, func(t *testing.T) {
			t.Parallel()
			proxy, cfg := newCutProxy(t, cfg, at)
			cfg.Confirm = true
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			c, err := Dial(ctx, cfg)
			require.NoError(t, err)
			t.Cleanup(func() { assert.NoError(t, c.Close()) })

			proxy.arm()
			c.abort()

			require.NoError(t, c.Publish(ctx, broker.Envelope{Exchange: "amq.topic", RoutingKey: "it", Body: []byte("m1")}))
			require.NoError(t, c.Sync(ctx))
			assert.Equal(t, int32(1), proxy.cuts.Load())
		})
		t.Run("consumer/"+name, func(t *testing.T) {
			t.Parallel()
			_, ch, q := openInput(t, cfg, "it_cut_"+name, 1)
			proxy, cfg := newCutProxy(t, cfg, at)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			proxy.arm()
			c, err := RedialConsumer(ctx, cfg, q)

			require.NoError(t, err)
			t.Cleanup(func() { assert.NoError(t, c.Close()) })
			assert.Equal(t, int32(1), proxy.cuts.Load())
			send(t, ch, q, 1)
			require.NoError(t, c.Run(ctx, func(m broker.Message) {
				assert.NoError(t, m.Ack())
				cancel()
			}))
			assert.ErrorIs(t, ctx.Err(), context.Canceled, "no message arrived")
		})
	}
}

// Without authentication_failure_close the broker takes 3 s to close the
// socket of a client with a wrong password, and gives no reason.
func TestIntegrationTheBrokerGivesTheReasonOfARefusal(t *testing.T) {
	cfg := requireBroker(t)
	wrongPassword, noVHost := cfg, cfg
	wrongPassword.Password = "wr0ng-value"
	noVHost.VHost = "/it-missing"
	cases := []struct {
		name string
		cfg  Config
		code int
		text string
	}{
		{"wrong_password", wrongPassword, amqp.AccessRefused, "ACCESS_REFUSED"},
		{"missing_vhost", noVHost, amqp.NotAllowed, "vhost /it-missing not found"},
	}
	calls := map[string]func(ctx context.Context, cfg Config) error{
		"dial": func(ctx context.Context, cfg Config) error {
			_, err := Dial(ctx, cfg)
			return err
		},
		"redial": func(ctx context.Context, cfg Config) error {
			_, err := RedialConsumer(ctx, cfg, Queue{Name: "it_refused_q", Exchange: "it_refused", BindingKey: "#", Prefetch: 1})
			return err
		},
	}
	for _, tc := range cases {
		for name, call := range calls {
			t.Run(tc.name+"/"+name, func(t *testing.T) {
				t.Parallel()
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				started := time.Now()

				err := call(ctx, tc.cfg)

				var refusal *amqp.Error
				require.ErrorAs(t, err, &refusal)
				assert.Equal(t, tc.code, refusal.Code)
				assert.ErrorContains(t, err, tc.text)
				assert.NotContains(t, err.Error(), "wr0ng-value")
				assert.Less(t, time.Since(started), 2*time.Second)
			})
		}
	}
}
