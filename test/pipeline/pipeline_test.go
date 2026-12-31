// Package pipeline runs the four programs as processes, against the RabbitMQ
// and the Redis of the local stack, and follows one tick from the simulator to
// the Redis channel.
package pipeline

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/chaugiakhang193/go-mini-feed/internal/config"
	"github.com/chaugiakhang193/go-mini-feed/internal/fix"
	"github.com/chaugiakhang193/go-mini-feed/internal/instrument"
	"github.com/chaugiakhang193/go-mini-feed/internal/relay"
	"github.com/chaugiakhang193/go-mini-feed/pkg/feed"
)

func TestIntegrationOneTickReachesRedisAsOneTrade(t *testing.T) {
	s := newStack(t)
	requireMulticast(t, s.env)
	quotes := s.tap(t, s.app.RabbitMQ.VHost, s.app.RabbitMQ.Exchanges.BidOffer, quotesQueue)
	copies := s.tap(t, s.app.Multiplexer.Replicas[0].VHost, s.app.RabbitMQ.Exchanges.Raw, copiesQueue)
	channel := s.subscribe(t)

	// A topic exchange drops what no queue is bound for. Every program starts
	// after the one that reads its output.
	consumer := s.start(t, "feed-consumer", "-config", s.appFile, "-board", boardKey, "-channel", redisChannel)
	consumer.waitForLog(t, "op=consumer_connected")
	processor := s.start(t, "feed-processor", "-config", s.appFile, "-http", "127.0.0.1:0")
	processor.waitForHealth(t)
	gateway := s.start(t, "feed-gateway", "-config", s.appFile, "-multicast", s.groupFile, "-http", "127.0.0.1:0")
	for _, g := range s.groups.Groups {
		gateway.waitForLog(t, "op=read_buffer group="+g.Name+" ")
	}
	gateway.waitForHealth(t)

	// The definition and the prices come from different groups, and nothing
	// orders one group behind another. A price that overtakes its definition
	// is dropped. The first run therefore sends its prices to a port nobody
	// reads, and the second run its definition.
	s.sendOneTickWithout(t, "price")
	processor.waitForMetric(t, `feed_processor_outcomes_total{outcome="acked"} 1`)
	before := time.Now().Truncate(time.Millisecond)
	s.sendOneTickWithout(t, "security_definition")
	after := time.Now()

	var trade relay.Trade
	require.NoError(t, json.Unmarshal(receive(t, channel), &trade))
	assert.WithinRange(t, trade.Time, before, after)
	assert.Equal(t, trade.Time.UnixMilli(), trade.UnixTime)
	assert.Equal(t, relay.Trade{
		Trade: feed.Trade{
			Symbol: "AAA", Board: "MAIN", Session: "CONT", Seq: 2, Time: trade.Time,
			Price: 64000, Volume: 200, Side: feed.SideBuy, CumVolume: 200, CumValue: 12_800_000,
			Open: 64000, High: 64000, Low: 64000,
		},
		UnixTime: trade.UnixTime,
	}, trade)

	// The trade is published before the message it came from is acknowledged.
	processor.waitForMetric(t, `feed_processor_outcomes_total{outcome="acked"} 3`)
	gateway.stop(t, os.Interrupt)
	processor.stop(t, syscall.SIGTERM)
	consumer.stop(t, os.Interrupt)

	assert.Contains(t, gateway.log(), "op=gateway_stopped packets.heartbeat=0 packets.price=2 packets.security_definition=1 packets.snapshot=0 published=3 unpublished=0 ")
	assert.NotContains(t, gateway.log(), "op=unroutable_total")
	assert.Contains(t, gateway.log(), "op=replica_stopped replica="+s.app.Multiplexer.Replicas[0].VHost+" sent=3 dropped=0 skipped=0 failed=0")
	assert.Contains(t, processor.log(), "op=processor_stopped received=3 acked=3 requeued=0 rejected=0 unsettled=0 published=2 ")
	assert.Contains(t, consumer.log(), "op=consumer_stopped relayed=1 copies=0 rejected=0 unsettled=0")

	// Redis keeps the order of a channel. A second trade would come before
	// the marker.
	require.NoError(t, s.redis(t, s.app.Redis.PubSubDB).Publish(t.Context(), redisChannel, "end").Err())
	assert.Equal(t, "end", string(receive(t, channel)))

	var quote feed.Quote
	bodies := quotes(1)
	require.Len(t, bodies, 1)
	require.NoError(t, json.Unmarshal(bodies[0], &quote))
	assert.Equal(t, "AAA", quote.Symbol)
	assert.Equal(t, int64(1), quote.Seq)
	assert.Equal(t, trade.Price, quote.Ask1Px, "the trade takes the best ask of the book before it")

	var types []string
	for _, body := range copies(3) {
		msg, err := fix.Decode(body)
		require.NoError(t, err)
		types = append(types, msg.MsgType())
	}
	assert.Equal(t, []string{fix.MsgSecurityDefinition, fix.MsgIncrementalRefresh, fix.MsgIncrementalRefresh}, types,
		"messages on the replica")

	var definition instrument.Definition
	s.record(t, s.app.Redis.SecDefDB, &definition)
	assert.Equal(t, "AAA", definition.Symbol)
	var day instrument.Day
	s.record(t, s.app.Redis.StockInfoDB, &day)
	assert.Equal(t, int64(200), day.CumVolume)

	for group, packets := range map[string]int{"security_definition": 1, "price": 2} {
		// The name of the day directory depends on when the packets came.
		files, err := filepath.Glob(filepath.Join(s.app.Gateway.RawLog.Dir, "*", s.groups.Market, group+".raw"))
		require.NoError(t, err)
		require.NotEmpty(t, files, "raw log of group %s", group)
		var raw []byte
		for _, file := range files {
			body, err := os.ReadFile(file)
			require.NoError(t, err)
			raw = append(raw, body...)
		}
		assert.Equal(t, packets, bytes.Count(raw, []byte("8=FIX.4.4\x01")), "packets in the raw log of group %s", group)
	}
}

func TestIntegrationGatewayCountsWhatNoQueueTakes(t *testing.T) {
	s := newStack(t)
	requireMulticast(t, s.env)
	gateway := s.start(t, "feed-gateway", "-config", s.appFile, "-multicast", s.groupFile, "-http", "127.0.0.1:0")
	for _, g := range s.groups.Groups {
		gateway.waitForLog(t, "op=read_buffer group="+g.Name+" ")
	}

	s.sendOneTick(t)

	gateway.waitForMetric(t, "feed_gateway_unroutable_total 3")
	gateway.stop(t, syscall.SIGTERM)
	assert.Contains(t, gateway.log(), "WARN op=unroutable_total count=3 ")
}

// A program that cannot start ends with status 1. It would otherwise look
// alive and pass nothing on.
func TestIntegrationStartUpFailureEndsTheProcess(t *testing.T) {
	const wrongPassword = "wrong-s3cr3t"
	s := newStack(t)
	taken := s.start(t, "feed-processor", "-config", s.appFile, "-http", "127.0.0.1:0")
	taken.waitForHealth(t)
	missingReplica := s.writeApp(t, func(app *config.App) {
		app.Multiplexer.Replicas = append(app.Multiplexer.Replicas, config.Replica{VHost: "/it-missing"})
	})
	refused := "RABBITMQ_PASSWORD=" + wrongPassword
	// The Redis of the stack has no password and takes any.
	locked := miniredis.RunT(t)
	locked.RequireAuth("right-s3cr3t")

	tests := []struct {
		name    string
		program string
		args    []string
		env     []string
		want    string
	}{
		{"processor with a wrong password", "feed-processor", []string{"-config", s.appFile}, []string{refused}, "op=processor_failed err="},
		{"processor with a wrong Redis password", "feed-processor", []string{"-config", s.appFile}, []string{"REDIS_ADDR=" + locked.Addr(), "REDIS_PASSWORD=" + wrongPassword}, "op=processor_failed err=redis "},
		{"consumer with a wrong password", "feed-consumer", []string{"-config", s.appFile, "-board", boardKey}, []string{refused}, "op=consumer_failed err="},
		{"gateway with a wrong password", "feed-gateway", []string{"-config", s.appFile, "-multicast", s.groupFile}, []string{refused}, "op=broker_connect_failed"},
		{"gateway with a missing replica vhost", "feed-gateway", []string{"-config", missingReplica, "-multicast", s.groupFile}, nil, "role=replica err="},
		{"processor on a taken monitor address", "feed-processor", []string{"-config", s.appFile, "-http", taken.monitorAddr(t)}, nil, "op=processor_failed err=monitor: "},
		{"gateway on a taken monitor address", "feed-gateway", []string{"-config", s.appFile, "-multicast", s.groupFile, "-http", taken.monitorAddr(t)}, nil, "op=monitor_start_failed err="},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			args := append([]string{"-http", "127.0.0.1:0"}, tt.args...)
			if tt.program == "feed-consumer" {
				args = tt.args // it has no monitor
			}
			p := s.startWith(t, tt.env, tt.program, args...)

			p.waitForExit(t, startLimit)

			assert.Equal(t, 1, p.cmd.ProcessState.ExitCode())
			assert.Contains(t, p.log(), tt.want)
			assert.NotContains(t, p.log(), wrongPassword)
		})
	}
}

// receive returns the next message of the channel.
func receive(t *testing.T, channel *redis.PubSub) []byte {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), arrivalLimit)
	defer cancel()
	m, err := channel.ReceiveMessage(ctx)
	require.NoError(t, err, "no message on the Redis channel")
	return []byte(m.Payload)
}
