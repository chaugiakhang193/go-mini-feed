package refstore

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"strconv"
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

// captureLog returns what the test logs. It may be read when nothing logs any
// more.
func captureLog(t *testing.T) *bytes.Buffer {
	t.Helper()
	var logged bytes.Buffer
	log.SetOutput(&logged)
	t.Cleanup(func() { log.SetOutput(os.Stderr) })
	return &logged
}

// limited returns a context that ends a LoadAll which would try forever.
func limited(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// Every answer here describes a state that passes. The log has one line for
// the start of the wait and one for its end.
func TestLoadAllOutlastsAServerThatIsNotReady(t *testing.T) {
	logged := captureLog(t)
	server := miniredis.RunT(t)
	answers := []string{
		"LOADING Redis is loading the dataset in memory",
		"ERR max number of clients reached",
		"MASTERDOWN Link with MASTER is down and replica-serve-stale-data is set to 'no'.",
		"BUSY Redis is busy running a script. You can only call SCRIPT KILL or SHUTDOWN NOSAVE.",
		"MISCONF Redis is configured to save RDB snapshots, but it's currently unable to persist to disk.",
	}
	var pings atomic.Int32
	server.Server().SetPreHook(func(c *miniserver.Peer, command string, _ ...string) bool {
		if command != "PING" {
			return false
		}
		n := int(pings.Add(1))
		if n > len(answers) {
			return false
		}
		c.WriteError(answers[n-1])
		return true
	})

	_, err := open(t, server.Addr()).LoadAll(limited(t))

	require.NoError(t, err)

	assert.Equal(t, 1, strings.Count(logged.String(), "WARN op=store_waiting addr="+server.Addr()))
	assert.Equal(t, 1, strings.Count(logged.String(), "op=store_ready addr="+server.Addr()+" attempts=6 "))
	assert.Equal(t, 1, strings.Count(logged.String(), "op=records_loaded instruments=0 "))
	assert.Equal(t, 3, strings.Count(logged.String(), "\n"), "lines in the log")
}

func TestLoadAllEndsWhenRedisRefuses(t *testing.T) {
	const password, wrongPassword = "right-s3cr3t", "wrong-s3cr3t"
	tests := []struct {
		name     string
		password string
		prepare  func(*miniredis.Miniredis)
		want     string
	}{
		{"a wrong password", wrongPassword, func(m *miniredis.Miniredis) { m.RequireAuth(password) }, "WRONGPASS"},
		{"no password", "", func(m *miniredis.Miniredis) { m.RequireAuth(password) }, "NOAUTH"},
		{"a database that does not exist", "", func(m *miniredis.Miniredis) {
			m.Server().SetPreHook(func(c *miniserver.Peer, command string, args ...string) bool {
				if command != "SELECT" || args[0] != "2" {
					return false
				}
				c.WriteError("ERR DB index is out of range")
				return true
			})
		}, "db 2: "},
		{"a user without MGET", "", func(m *miniredis.Miniredis) { refuseMGet(m, 1) }, "read 1 records from db 1: NOPERM"},
		{"a user without MGET on the day records", "", func(m *miniredis.Miniredis) { refuseMGet(m, 2) }, "read 1 records from db 2: NOPERM"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logged := captureLog(t)
			server := miniredis.RunT(t)
			tt.prepare(server)
			s := Open(Config{Addr: server.Addr(), Password: tt.password, DefinitionDB: 1, DayDB: 2})
			t.Cleanup(func() { _ = s.Close() })

			_, err := s.LoadAll(limited(t))

			require.ErrorContains(t, err, "redis "+server.Addr()+": ")
			assert.ErrorContains(t, err, tt.want)
			assert.Empty(t, logged.String())
			assert.NotContains(t, err.Error(), "s3cr3t")
		})
	}
}

// refuseMGet saves one definition and refuses the MGET with the number nth.
// LoadAll reads the definitions with the first one and the days with the second.
func refuseMGet(server *miniredis.Miniredis, nth int32) {
	server.DB(1).Set("MAIN:AAA", "{}")
	var calls atomic.Int32
	server.Server().SetPreHook(func(c *miniserver.Peer, command string, _ ...string) bool {
		if command != "MGET" || calls.Add(1) != nth {
			return false
		}
		c.WriteError("NOPERM this user has no permissions to run the 'mget' command")
		return true
	})
}

// servePages answers SCAN with one page after the other. miniredis itself puts
// all keys into one. before gets the index of the page, and the server drops
// the connection when it returns false.
func servePages(server *miniredis.Miniredis, pages [][]string, before func(page int) bool) {
	server.Server().SetPreHook(func(c *miniserver.Peer, command string, args ...string) bool {
		if command != "SCAN" {
			return false
		}
		page, err := strconv.Atoi(args[0])
		if err != nil || page >= len(pages) {
			c.WriteError("ERR invalid cursor")
			return true
		}
		if !before(page) {
			c.Close()
			return true
		}
		c.WriteLen(2)
		c.WriteBulk(strconv.Itoa((page + 1) % len(pages)))
		c.WriteLen(len(pages[page]))
		for _, k := range pages[page] {
			c.WriteBulk(k)
		}
		return true
	})
}

func TestLoadAllReturnsWhatLoadDoes(t *testing.T) {
	logged := captureLog(t)
	server := miniredis.RunT(t)
	first := open(t, server.Addr())
	keys := map[string]instrument.Key{}
	for _, id := range []string{"FULL", "NODAY", "OLDDAY", "BADDAY", "BAD"} {
		k := instrument.Key{SecurityID: id, Board: "MAIN"}
		keys[id] = k
		first.SaveDefinition(k, record(25000))
		if id != "NODAY" {
			first.SaveDay(k, record(25000))
		}
	}
	require.NoError(t, first.Close())
	today := instrument.Record{Definition: instrument.Definition{Symbol: "AAA", SentAt: sentAt.Add(24 * time.Hour)}}
	second := open(t, server.Addr())
	second.SaveDefinition(keys["OLDDAY"], today)
	require.NoError(t, second.Close())
	require.NoError(t, server.DB(2).Set("MAIN:BADDAY", "{"))
	require.NoError(t, server.DB(1).Set("MAIN:BAD", "{"))
	require.NoError(t, server.DB(1).Set("NOBOARD", "{}"))
	server.DB(1).HSet("MAIN:HASH", "a", "b")
	servePages(server, [][]string{{"MAIN:BAD", "MAIN:FULL"}, {}, {"MAIN:BADDAY", "MAIN:HASH", "MAIN:NODAY", "MAIN:OLDDAY", "NOBOARD"}},
		func(int) bool { return true })
	s := open(t, server.Addr())

	records, err := s.LoadAll(limited(t))

	require.NoError(t, err)
	noDay := record(25000)
	noDay.Day = instrument.Day{}
	assert.Equal(t, map[instrument.Key]instrument.Record{
		keys["FULL"]: record(25000), keys["NODAY"]: noDay, keys["OLDDAY"]: today,
	}, records)
	for _, k := range keys {
		got, ok, _ := s.load(k)
		want, found := records[k]
		assert.Equal(t, found, ok, k.SecurityID)
		assert.Equal(t, want, got, k.SecurityID)
	}
	assert.Contains(t, logged.String(), "WARN op=records_left_out count=4 first_err=decode MAIN:BAD from db 1: ")
	assert.Contains(t, logged.String(), "op=records_loaded instruments=3 ")
}

// The connection breaks after the first page. The record of that page is gone
// when Redis is back.
func TestLoadAllStartsOverWhenRedisGoesAway(t *testing.T) {
	logged := captureLog(t)
	server := miniredis.RunT(t)
	first := open(t, server.Addr())
	gone, kept := instrument.Key{SecurityID: "A", Board: "MAIN"}, instrument.Key{SecurityID: "B", Board: "MAIN"}
	first.SaveDefinition(gone, record(25000))
	first.SaveDefinition(kept, record(25000))
	require.NoError(t, first.Close())
	broken := false
	pages := [][]string{{"MAIN:A"}, {"MAIN:B"}}
	servePages(server, pages, func(page int) bool {
		if page == 0 || broken {
			return true
		}
		broken = true
		server.DB(1).Del("MAIN:A")
		return false
	})

	records, err := open(t, server.Addr()).LoadAll(limited(t))

	require.NoError(t, err)
	assert.Contains(t, records, kept)
	assert.NotContains(t, records, gone)
	assert.Equal(t, 1, strings.Count(logged.String(), "WARN op=store_waiting "))
	assert.Contains(t, logged.String(), "op=store_ready addr="+server.Addr()+" attempts=2 ")
}

// writerFunc is an io.Writer.
type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(b []byte) (int, error) { return f(b) }

func TestLoadAllEndsWithTheContext(t *testing.T) {
	listen := func(t *testing.T) net.Listener {
		listener, err := net.Listen("tcp4", "127.0.0.1:0")
		require.NoError(t, err)
		t.Cleanup(func() { listener.Close() })
		return listener
	}
	tests := []struct {
		name string
		// hold returns the address of a server that is not ready and calls
		// reached when LoadAll waits for it.
		hold func(t *testing.T, reached func()) (addr string)
	}{
		{"between two attempts", func(t *testing.T, reached func()) string {
			log.SetOutput(writerFunc(func(b []byte) (int, error) {
				reached()
				return len(b), nil
			}))
			t.Cleanup(func() { log.SetOutput(os.Stderr) })
			listener := listen(t)
			listener.Close()
			return listener.Addr().String()
		}},
		{"during a call to a server that never answers", func(t *testing.T, reached func()) string {
			listener := listen(t)
			go func() {
				conn, err := listener.Accept()
				if err != nil {
					return
				}
				reached()
				_, _ = io.Copy(io.Discard, conn) // until the client closes
				conn.Close()
			}()
			return listener.Addr().String()
		}},
		{"between two pages from a server that hangs", func(t *testing.T, reached func()) string {
			server := miniredis.RunT(t)
			release := make(chan struct{})
			t.Cleanup(func() { close(release) })
			servePages(server, [][]string{{"MAIN:A"}, {"MAIN:B"}}, func(page int) bool {
				if page == 1 {
					reached()
					<-release
				}
				return true
			})
			return server.Addr()
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			s := open(t, tt.hold(t, cancel))
			result := make(chan error, 1)

			go func() {
				_, err := s.LoadAll(ctx)
				result <- err
			}()

			select {
			case err := <-result:
				assert.Equal(t, context.Canceled, err)
			case <-time.After(10 * time.Second):
				require.FailNow(t, "LoadAll goes on after the end of ctx")
			}
		})
	}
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
