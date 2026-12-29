package main

import (
	"context"
	"net"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/chaugiakhang193/go-mini-feed/internal/config"
)

func TestEachChoiceOfBoardsHasItsOwnQueue(t *testing.T) {
	app, err := config.LoadApp("../../configs/config.yaml")
	require.NoError(t, err)

	all, err := tradeQueue(app, "")
	require.NoError(t, err)
	main, err := tradeQueue(app, "main")
	require.NoError(t, err)
	_, err = tradeQueue(app, "MAIN")

	assert.Equal(t, "#", all.BindingKey)
	assert.Equal(t, "main", main.BindingKey)
	assert.NotEqual(t, all.Name, main.Name)
	assert.Equal(t, app.RabbitMQ.Exchanges.Matched, main.Exchange)
	assert.ErrorContains(t, err, `want one of ["main" "odd" "pt"]`)
}

// closedPort returns an address of this host that refuses connections.
func closedPort(t *testing.T) *net.TCPAddr {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	require.NoError(t, ln.Close())
	return ln.Addr().(*net.TCPAddr)
}

// The trades would wait in the queue for a Redis that was never there. The
// error names the server that is down and no password.
func TestRunStopsWithoutRedisOrBroker(t *testing.T) {
	app, err := config.LoadApp("../../configs/config.yaml")
	require.NoError(t, err)
	queue, err := tradeQueue(app, "")
	require.NoError(t, err)
	redisServer := miniredis.RunT(t)
	redisServer.RequireAuth("redis-s3cr3t")
	redisDown, brokerDown := closedPort(t), closedPort(t)

	tests := []struct {
		name      string
		redisAddr string
		want      string
	}{
		{"redis down", redisDown.String(), "redis " + redisDown.String() + ": "},
		{"broker down", redisServer.Addr(), "dial " + brokerDown.String()},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := &config.Env{
				RabbitMQHost: brokerDown.IP.String(), RabbitMQPort: brokerDown.Port,
				RabbitMQUser: "lab", RabbitMQPassword: "broker-s3cr3t",
				RedisAddr: tt.redisAddr, RedisPassword: "redis-s3cr3t",
			}

			err := run(context.Background(), app, env, queue, "match")

			require.ErrorContains(t, err, tt.want)
			assert.NotContains(t, err.Error(), "s3cr3t")
		})
	}
}
