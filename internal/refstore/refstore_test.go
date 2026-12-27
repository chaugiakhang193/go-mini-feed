package refstore

import (
	"bytes"
	"context"
	"fmt"
	"log"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/alicebob/miniredis/v2"
	miniserver "github.com/alicebob/miniredis/v2/server"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/chaugiakhang193/go-mini-feed/internal/instrument"
)

var (
	key    = instrument.Key{SecurityID: "XX000000AAA1", Board: "MAIN"}
	sentAt = time.Date(2026, 3, 2, 1, 30, 0, 0, time.UTC)
)

func record(last int64) instrument.Record {
	return instrument.Record{
		Definition: instrument.Definition{Symbol: "AAA", SentAt: sentAt},
		Day: instrument.Day{
			Book: instrument.Book{
				Bids: [instrument.Depth]instrument.Level{{Price: 24950, Size: 100}},
				Asks: [instrument.Depth]instrument.Level{{Price: 25000, Size: 200}},
			},
			Traded: true, Last: last, CumVolume: 100, Open: 25000, High: 25100, Low: 24900,
		},
	}
}

func open(t *testing.T, addr string) *Store {
	t.Helper()
	s := Open(Config{Addr: addr, DefinitionDB: 1, DayDB: 2})
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func save(s *Store, r instrument.Record) {
	s.SaveDefinition(key, r)
	s.SaveDay(key, r)
}

// eventuallyLoads waits until the writer of another Store has written want.
func eventuallyLoads(t *testing.T, s *Store, want instrument.Record) {
	t.Helper()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		got, ok, err := s.load(key)
		assert.NoError(c, err)
		assert.True(c, ok)
		assert.Equal(c, want, got)
	}, 5*time.Second, 10*time.Millisecond)
}

func TestASecondStoreLoadsWhatTheFirstSaved(t *testing.T) {
	server := miniredis.RunT(t)
	first, second := open(t, server.Addr()), open(t, server.Addr())

	save(first, record(25000))
	eventuallyLoads(t, second, record(25000))
	first.SaveDay(key, record(25100))
	eventuallyLoads(t, second, record(25100))

	assert.True(t, server.DB(1).Exists("MAIN:XX000000AAA1"))
	assert.True(t, server.DB(2).Exists("MAIN:XX000000AAA1"))
	assert.Equal(t, expiry, server.DB(1).TTL("MAIN:XX000000AAA1"))
	assert.Equal(t, expiry, server.DB(2).TTL("MAIN:XX000000AAA1"))
}

func TestSaveDayRestoresTheRecordAfterRedisIsEmptied(t *testing.T) {
	server := miniredis.RunT(t)
	first := open(t, server.Addr())
	save(first, record(25000))
	eventuallyLoads(t, first, record(25000))

	server.FlushAll()
	want := record(25100)
	first.SaveDay(key, want)
	require.NoError(t, first.Close())

	got, ok := open(t, server.Addr()).Load(key)
	require.True(t, ok, "the next day write must restore the definition")
	assert.Equal(t, want, got)
}

func TestSaveDayKeepsTheDefinitionInRedisAndRefreshesItsTTL(t *testing.T) {
	server := miniredis.RunT(t)
	first, second := open(t, server.Addr()), open(t, server.Addr())
	old := record(25000)
	save(first, old)
	eventuallyLoads(t, second, old)

	newer := instrument.Record{
		Definition: instrument.Definition{Symbol: "AAB", SentAt: sentAt.Add(24 * time.Hour)},
	}
	second.SaveDefinition(key, newer)
	require.NoError(t, second.Close())
	server.FastForward(time.Hour)
	assert.Equal(t, expiry-time.Hour, server.DB(1).TTL(redisKey(key)))

	old.Day.Last = 25100
	first.SaveDay(key, old)
	require.NoError(t, first.Close())

	got, ok, err := open(t, server.Addr()).load(key)
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, newer.Definition, got.Definition)
	assert.Empty(t, got.Day)
	assert.Equal(t, expiry, server.DB(1).TTL(redisKey(key)))
	assert.Equal(t, expiry, server.DB(2).TTL(redisKey(key)))
}

func TestSaveDefinitionTakesPriorityOverSaveDay(t *testing.T) {
	for _, retry := range []bool{false, true} {
		t.Run(fmt.Sprintf("retry=%t", retry), func(t *testing.T) {
			server := miniredis.RunT(t)
			cfg := Config{Addr: server.Addr()}
			s := &Store{
				definitions: newClient(cfg, 1),
				days:        newClient(cfg, 2),
				pending:     newBatch(),
			}
			t.Cleanup(func() {
				_ = s.definitions.Close()
				_ = s.days.Close()
			})
			ctx := context.Background()
			newer := instrument.Record{
				Definition: instrument.Definition{Symbol: "AAB", SentAt: sentAt.Add(24 * time.Hour)},
			}
			s.SaveDefinition(key, newer)

			old := record(25000)
			if retry {
				server.Server().SetPreHook(func(c *miniserver.Peer, command string, _ ...string) bool {
					if command != "SET" {
						return false
					}
					s.SaveDay(key, old)
					c.WriteError("LOADING")
					return true
				})
				require.ErrorContains(t, s.write(ctx), "LOADING")
				server.Server().SetPreHook(nil)
			} else {
				s.SaveDay(key, old)
			}
			require.NoError(t, s.write(ctx))

			got, ok, err := s.load(key)
			require.NoError(t, err)
			require.True(t, ok)
			assert.Equal(t, newer.Definition, got.Definition)
			assert.Empty(t, got.Day)
		})
	}
}

func TestCloseWritesWhatIsPending(t *testing.T) {
	server := miniredis.RunT(t)
	first := open(t, server.Addr())
	save(first, record(25000))

	require.NoError(t, first.Close())
	require.NoError(t, first.Close(), "a second Close")

	got, ok, err := open(t, server.Addr()).load(key)
	require.NoError(t, err)
	assert.True(t, ok)
	assert.Equal(t, record(25000), got)
}

func TestLoadOfAnUnknownKey(t *testing.T) {
	_, ok, err := open(t, miniredis.RunT(t).Addr()).load(key)

	assert.NoError(t, err)
	assert.False(t, ok)
}

// A crash between the two databases leaves the day of yesterday next to the
// definition of today.
func TestLoadLeavesOutTheDayOfAnotherDefinition(t *testing.T) {
	server := miniredis.RunT(t)
	first := open(t, server.Addr())
	save(first, record(25000))
	require.NoError(t, first.Close())

	second := open(t, server.Addr())
	today := instrument.Record{Definition: instrument.Definition{Symbol: "AAA", SentAt: sentAt.Add(24 * time.Hour)}}
	second.SaveDefinition(key, today)
	require.NoError(t, second.Close())

	got, ok, err := open(t, server.Addr()).load(key)
	require.NoError(t, err)
	assert.True(t, ok)
	assert.Equal(t, today, got)
}

func TestAnOutageIsLoggedOnce(t *testing.T) {
	var logged bytes.Buffer
	log.SetOutput(&logged)
	defer log.SetOutput(os.Stderr)
	server := miniredis.RunT(t)
	s := &Store{definitions: newClient(Config{Addr: server.Addr()}, 1), days: newClient(Config{Addr: server.Addr()}, 2)}
	defer func() { _ = s.definitions.Close(); _ = s.days.Close() }()

	server.Close()
	for range 3 {
		_, ok := s.Load(key)
		assert.False(t, ok)
	}
	require.NoError(t, server.Restart())
	s.Load(key)
	s.Load(key)

	assert.Equal(t, 1, strings.Count(logged.String(), "WARN op=record_read_failed"))
	assert.Equal(t, 1, strings.Count(logged.String(), "op=record_read_recovered failures=3"))
}

func TestLoadReportsARecordThatIsNoJSON(t *testing.T) {
	server := miniredis.RunT(t)
	require.NoError(t, server.DB(1).Set("MAIN:XX000000AAA1", "{"))

	_, ok, err := open(t, server.Addr()).load(key)

	assert.False(t, ok)
	assert.ErrorContains(t, err, "decode MAIN:XX000000AAA1 from db 1")
}

// The records of an outage are written when Redis is back, in their latest
// state.
func TestRecordsSurviveAnOutageOfRedis(t *testing.T) {
	server := miniredis.RunT(t)
	first := open(t, server.Addr())
	require.NoError(t, first.Ping(context.Background()))
	server.Close()

	save(first, record(25000))
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.Error(c, first.write(context.Background()))
	}, 5*time.Second, 10*time.Millisecond)
	first.SaveDay(key, record(25100))
	assert.Error(t, first.write(context.Background()))
	_, _, err := first.load(key)
	assert.Error(t, err)
	assert.Error(t, first.Ping(context.Background()))

	require.NoError(t, server.Restart())
	eventuallyLoads(t, open(t, server.Addr()), record(25100))
}

// A state that comes while the write of the one before it fails must not be
// replaced by it.
func TestAFailedWriteDoesNotUndoANewerSave(t *testing.T) {
	redis := miniredis.RunT(t)
	s := open(t, redis.Addr())
	want := record(25100)
	want.Definition.Symbol = "AAB"
	want.Definition.SentAt = sentAt.Add(24 * time.Hour)
	var once sync.Once
	redis.Server().SetPreHook(func(c *miniserver.Peer, command string, _ ...string) bool {
		refused := false
		if command == "SET" {
			once.Do(func() {
				save(s, want)
				c.WriteError("LOADING")
				refused = true
			})
		}
		return refused
	})

	save(s, record(25000))
	require.Eventually(t, func() bool {
		return redis.DB(2).Exists(redisKey(key))
	}, 5*time.Second, 10*time.Millisecond)

	got, ok, err := s.load(key)
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, want.Definition, got.Definition)
	assert.Equal(t, want.Day, got.Day)
}

// The definition goes first, and a failed write of the day repeats the day
// alone.
func TestAFailedWriteOfTheDayIsRepeated(t *testing.T) {
	server := miniredis.RunT(t)
	cfg := Config{Addr: server.Addr()}
	s := &Store{definitions: newClient(cfg, 1), days: newClient(cfg, 2), pending: newBatch()}
	t.Cleanup(func() {
		_ = s.definitions.Close()
		_ = s.days.Close()
	})
	var writes []string
	server.Server().SetPreHook(func(c *miniserver.Peer, command string, args ...string) bool {
		if command != "SET" {
			return false
		}
		if !strings.Contains(args[1], "defined_at") {
			writes = append(writes, "definition")
			return false
		}
		writes = append(writes, "day")
		if len(writes) == 2 {
			c.WriteError("LOADING")
			return true
		}
		return false
	})
	save(s, record(25000))

	require.ErrorContains(t, s.write(context.Background()), "LOADING")
	require.NoError(t, s.write(context.Background()))

	assert.Equal(t, []string{"definition", "day", "day"}, writes)
	got, ok, err := s.load(key)
	require.NoError(t, err)
	assert.True(t, ok)
	assert.Equal(t, record(25000), got)
}

// A record without its day would replace the totals in Redis with the next
// SaveDay. Each read is sent once.
func TestLoadFailsWithoutTheDay(t *testing.T) {
	server := miniredis.RunT(t)
	first := open(t, server.Addr())
	save(first, record(25000))
	require.NoError(t, first.Close())
	var gets atomic.Int32
	server.Server().SetPreHook(func(c *miniserver.Peer, command string, _ ...string) bool {
		if command != "GET" || gets.Add(1) == 1 {
			return false
		}
		c.WriteError("LOADING Redis is loading the dataset in memory")
		return true
	})

	got, ok, err := open(t, server.Addr()).load(key)

	assert.ErrorContains(t, err, "LOADING")
	assert.False(t, ok)
	assert.Empty(t, got)
	assert.Equal(t, int32(2), gets.Load())
}

// The writer is in the middle of an older state when Close is called. The
// server gets the last state after it.
func TestCloseWaitsForTheWriter(t *testing.T) {
	server := miniredis.RunT(t)
	s := open(t, server.Addr())
	last := record(25100)
	last.Definition.SentAt = sentAt.Add(24 * time.Hour)
	arrived := make(chan struct{})
	var writes atomic.Int32
	var written atomic.Bool
	server.Server().SetPreHook(func(_ *miniserver.Peer, command string, _ ...string) bool {
		if command == "SET" && writes.Add(1) == 1 {
			close(arrived)
			time.Sleep(callTimeout / 2)
			written.Store(true)
		}
		return false
	})
	save(s, record(25000))
	<-arrived
	save(s, last)

	require.NoError(t, s.Close())

	assert.True(t, written.Load(), "Close returned while the writer was busy")
	server.Server().SetPreHook(nil)
	got, ok, err := open(t, server.Addr()).load(key)
	require.NoError(t, err)
	assert.True(t, ok)
	assert.Equal(t, last, got)
}

// silent is a Redis server that takes commands and never answers.
type silent struct{}

func (silent) DialHook(next redis.DialHook) redis.DialHook          { return next }
func (silent) ProcessHook(next redis.ProcessHook) redis.ProcessHook { return next }

func (silent) ProcessPipelineHook(redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, _ []redis.Cmder) error {
		<-ctx.Done()
		return ctx.Err()
	}
}

// Close finds the writer in the middle of a write and the ticker of the writer
// ready again. It waits for that write and makes one of its own. A writer that
// leaves the choice to select passes a single round half of the time.
func TestCloseDoesNotWaitForAnotherWrite(t *testing.T) {
	for range 20 {
		synctest.Test(t, func(t *testing.T) {
			// The library looks up a host name when it creates a client. An
			// address needs no lookup.
			s := Open(Config{Addr: "192.0.2.1:6379", DefinitionDB: 1, DayDB: 2})
			s.definitions.AddHook(silent{})
			save(s, record(25000))
			time.Sleep(writeInterval + callTimeout/2)

			start := time.Now()
			err := s.Close()

			assert.ErrorIs(t, err, context.DeadlineExceeded)
			assert.Equal(t, callTimeout/2+callTimeout, time.Since(start))
		})
	}
}

func TestCloseReportsAFailedWrite(t *testing.T) {
	server := miniredis.RunT(t)
	s := open(t, server.Addr())
	server.Close()
	save(s, record(25000))

	assert.ErrorContains(t, s.Close(), "write 1 records to db 1")
}

// Each answer comes in time, and both together take longer than callTimeout.
func TestLoadLimitsBothReadsTogether(t *testing.T) {
	server := miniredis.RunT(t)
	first := open(t, server.Addr())
	save(first, record(25000))
	require.NoError(t, first.Close())
	server.Server().SetPreHook(func(_ *miniserver.Peer, command string, _ ...string) bool {
		if command == "GET" {
			time.Sleep(callTimeout * 3 / 5)
		}
		return false
	})

	_, _, err := open(t, server.Addr()).load(key)

	assert.Error(t, err)
}

// A Load must not hold a partition when the server takes the connection and
// never answers.
func TestLoadGivesUpOnASilentServer(t *testing.T) {
	silent := miniredis.RunT(t)
	s := open(t, silent.Addr())
	release := make(chan struct{})
	defer close(release)
	silent.Server().SetPreHook(func(*miniserver.Peer, string, ...string) bool {
		<-release
		return false
	})

	start := time.Now()
	_, _, err := s.load(key)

	assert.Error(t, err)
	assert.Less(t, time.Since(start), 4*callTimeout)
}

func TestConcurrentSaves(t *testing.T) {
	server := miniredis.RunT(t)
	s := open(t, server.Addr())
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			k := instrument.Key{SecurityID: fmt.Sprint(i), Board: "MAIN"}
			for n := range int64(500) {
				r := record(n)
				s.SaveDefinition(k, r)
				s.SaveDay(k, r)
			}
		})
	}
	wg.Wait()
	require.NoError(t, s.Close())

	after := open(t, server.Addr())
	for i := range 8 {
		got, ok, err := after.load(instrument.Key{SecurityID: fmt.Sprint(i), Board: "MAIN"})
		require.NoError(t, err)
		require.True(t, ok)
		assert.Equal(t, int64(499), got.Day.Last)
	}
}
