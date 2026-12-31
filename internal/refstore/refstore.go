// Package refstore keeps the instrument records of the processor in Redis. A
// processor that starts in the middle of the day finds the definitions there
// that the exchange sent before the open.
package refstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"maps"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/chaugiakhang193/go-mini-feed/internal/instrument"
)

const (
	// writeInterval is the time between two writes. A process that is killed
	// loses the changes since the last one.
	writeInterval = 100 * time.Millisecond

	// callTimeout bounds one round trip to Redis. A partition waits that long
	// at most for a lookup.
	callTimeout = 500 * time.Millisecond

	// waitInterval is the pause between two attempts of WaitReady.
	waitInterval = 500 * time.Millisecond

	// expiry is longer than a trading day and shorter than the time from one
	// day to the next. Totals of yesterday are gone when the market opens.
	expiry = 12 * time.Hour
)

// Config names the Redis server and its two databases.
type Config struct {
	Addr         string
	Password     string
	DefinitionDB int
	DayDB        int
}

// Store is an instrument.Store in Redis. The definitions and the days are in
// two databases under the same keys, as JSON. The Save methods only note the
// record. One goroutine writes the noted records, all of them in one round
// trip per database. While Redis is down it keeps the latest state of every
// instrument and tries again.
//
// It is safe for concurrent use.
type Store struct {
	definitions *redis.Client
	days        *redis.Client

	mu      sync.Mutex
	pending batch

	reads  outage
	writes outage

	stop      context.CancelFunc
	done      chan struct{} // closed when the writer has returned
	closeOnce sync.Once
	closeErr  error
}

var _ instrument.Store = (*Store)(nil)

// batch is what has to be written, by key. A later state replaces an earlier
// one, and the size is limited by the number of instruments.
type batch struct {
	definitions map[string]pendingValue[instrument.Definition]
	days        map[string]pendingValue[savedDay]
}

type pendingValue[V any] struct {
	value         V
	onlyIfMissing bool
}

// savedDay is a Day in Redis. The two databases are not written in one
// transaction. DefinedAt says which definition the day belongs to.
type savedDay struct {
	DefinedAt time.Time `json:"defined_at"`
	instrument.Day
}

func newBatch() batch {
	return batch{
		definitions: make(map[string]pendingValue[instrument.Definition]),
		days:        make(map[string]pendingValue[savedDay]),
	}
}

// quiet drops the log lines of the Redis library. It writes one per failed
// dial, which is ten a second while Redis is down. The Store reports an
// outage once.
type quiet struct{}

func (quiet) Printf(context.Context, string, ...any) {}

// Open returns a Store and starts its writer. It does not wait for Redis. The
// caller has to Close the Store. Open silences the logger of the Redis library
// for the whole process.
func Open(cfg Config) *Store {
	redis.SetLogger(quiet{})
	ctx, stop := context.WithCancel(context.Background())
	s := &Store{
		definitions: newClient(cfg, cfg.DefinitionDB),
		days:        newClient(cfg, cfg.DayDB),
		pending:     newBatch(),
		stop:        stop,
		done:        make(chan struct{}),
	}
	go func() {
		defer close(s.done)
		s.writeLoop(ctx)
	}()
	return s
}

// newClient turns off the retries of the library. A lookup must not hold a
// partition for long, and the writer has its own retry.
func newClient(cfg Config, db int) *redis.Client {
	return redis.NewClient(&redis.Options{
		Addr:                  cfg.Addr,
		Password:              cfg.Password,
		DB:                    db,
		Protocol:              2,
		MaxRetries:            -1,
		DialerRetries:         1,
		DialTimeout:           callTimeout,
		ReadTimeout:           callTimeout,
		WriteTimeout:          callTimeout,
		ContextTimeoutEnabled: true,
	})
}

// Ping reports whether Redis answers for both databases.
func (s *Store) Ping(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	for _, db := range []*redis.Client{s.definitions, s.days} {
		if err := db.Ping(ctx).Err(); err != nil {
			return fmt.Errorf("ping db %d: %w", db.Options().DB, err)
		}
	}
	return nil
}

// WaitReady returns nil once Redis answers for both databases. It tries again
// for as long as Redis is down, hangs or loads its data, and logs only the
// first failure. It returns an error when Redis refuses the connection, for a
// wrong password for example, and the error of ctx when ctx ends first. The
// error never contains the password.
func (s *Store) WaitReady(ctx context.Context) error {
	addr, start := s.definitions.Options().Addr, time.Now()
	for attempt := 1; ; attempt++ {
		err := s.Ping(ctx)
		if err == nil {
			log.Printf("op=store_ready addr=%s attempts=%d ms=%d", addr, attempt, time.Since(start).Milliseconds())
			return nil
		}
		if refused(err) {
			return fmt.Errorf("redis %s: %w", addr, err)
		}
		if attempt == 1 {
			log.Printf("WARN op=store_waiting addr=%s effect=no messages are received until Redis answers err=%v", addr, err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(waitInterval):
		}
	}
}

// refused reports whether err is an answer of Redis that stays the same on the
// next attempt. A server that loads its data, runs a long script, has no
// connection left, is a replica without its master or cannot save a snapshot
// answers with an error too, and that state can pass.
func refused(err error) bool {
	var answer redis.Error
	if !errors.As(err, &answer) {
		return false
	}
	return !redis.IsLoadingError(err) && !redis.IsMaxClientsError(err) && !redis.IsMasterDownError(err) &&
		!redis.HasErrorPrefix(err, "BUSY ") && !redis.HasErrorPrefix(err, "MISCONF ")
}

// Load reads the record of key. A day that belongs to another definition is
// left out.
func (s *Store) Load(key instrument.Key) (instrument.Record, bool) {
	r, ok, err := s.load(key)
	s.reads.observe("record_read", err)
	return r, ok
}

func (s *Store) load(key instrument.Key) (instrument.Record, bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), callTimeout)
	defer cancel()

	var r instrument.Record
	ok, err := get(ctx, s.definitions, redisKey(key), &r.Definition)
	if err != nil || !ok {
		return instrument.Record{}, false, err
	}
	var day savedDay
	ok, err = get(ctx, s.days, redisKey(key), &day)
	if err != nil {
		return instrument.Record{}, false, err
	}
	if ok && day.DefinedAt.Equal(r.Definition.SentAt) {
		r.Day = day.Day
	}
	return r, true, nil
}

func get(ctx context.Context, db *redis.Client, key string, out any) (bool, error) {
	value, err := db.Get(ctx, key).Bytes()
	if errors.Is(err, redis.Nil) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("read %s from db %d: %w", key, db.Options().DB, err)
	}
	if err := json.Unmarshal(value, out); err != nil {
		return false, fmt.Errorf("decode %s from db %d: %w", key, db.Options().DB, err)
	}
	return true, nil
}

func redisKey(k instrument.Key) string { return k.Board + ":" + k.SecurityID }

// SaveDefinition notes the definition of r for the next write.
func (s *Store) SaveDefinition(key instrument.Key, r instrument.Record) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pending.definitions[redisKey(key)] = pendingValue[instrument.Definition]{value: r.Definition}
}

// SaveDay notes the day and its definition for the next write. The definition
// is needed to load the day if Redis has lost the record.
func (s *Store) SaveDay(key instrument.Key, r instrument.Record) {
	s.mu.Lock()
	defer s.mu.Unlock()
	k := redisKey(key)
	b := &s.pending
	b.keepDefinition(k, pendingValue[instrument.Definition]{value: r.Definition, onlyIfMissing: true})
	b.days[k] = pendingValue[savedDay]{value: savedDay{DefinedAt: r.Definition.SentAt, Day: r.Day}}
}

// keepDefinition gives an explicit definition priority over a copy carried by a day.
func (b *batch) keepDefinition(key string, definition pendingValue[instrument.Definition]) {
	if pending, ok := b.definitions[key]; definition.onlyIfMissing && ok && !pending.onlyIfMissing {
		return
	}
	b.definitions[key] = definition
}

// Close writes what is pending and closes the connections. Only one attempt
// is made. The Save methods must not be called any more. It is safe to call
// more than once.
func (s *Store) Close() error {
	s.closeOnce.Do(func() {
		s.stop()
		<-s.done
		ctx, cancel := context.WithTimeout(context.Background(), callTimeout)
		defer cancel()
		s.closeErr = errors.Join(s.write(ctx), s.definitions.Close(), s.days.Close())
	})
	return s.closeErr
}

// writeLoop writes the pending records every writeInterval until ctx ends.
func (s *Store) writeLoop(ctx context.Context) {
	ticker := time.NewTicker(writeInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		// A select with both cases ready picks one at random. The ticker is ready
		// again after a write longer than writeInterval.
		if ctx.Err() != nil {
			return
		}
		// A write that has begun is finished, also when ctx ends.
		writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), callTimeout)
		err := s.write(writeCtx)
		cancel()
		s.writes.observe("record_write", err)
	}
}

// outage logs the first of a series of failures and the call that ends the
// series.
type outage struct {
	mu       sync.Mutex
	failures int
}

func (o *outage) observe(op string, err error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	switch {
	case err != nil:
		o.failures++
		if o.failures == 1 {
			log.Printf("WARN op=%s_failed err=%v", op, err)
		}
	case o.failures > 0:
		log.Printf("op=%s_recovered failures=%d", op, o.failures)
		o.failures = 0
	}
}

// write sends the pending records. The records of a failed write become
// pending again, except where a newer state has come meanwhile.
func (s *Store) write(ctx context.Context) error {
	s.mu.Lock()
	b := s.pending
	s.pending = newBatch()
	s.mu.Unlock()

	// A day is only loaded together with its definition, which goes first.
	err := set(ctx, s.definitions, b.definitions)
	if err == nil {
		clear(b.definitions)
		err = set(ctx, s.days, b.days)
	}
	if err == nil {
		return nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	for key, definition := range s.pending.definitions {
		b.keepDefinition(key, definition)
	}
	maps.Copy(b.days, s.pending.days)
	s.pending = b
	return err
}

// set writes the values as JSON in one round trip.
func set[V any](ctx context.Context, db *redis.Client, values map[string]pendingValue[V]) error {
	if len(values) == 0 {
		return nil
	}
	pipe := db.Pipeline()
	for key, v := range values {
		body, err := json.Marshal(v.value)
		if err != nil {
			return fmt.Errorf("encode %s: %w", key, err)
		}
		if v.onlyIfMissing {
			// A day can restore a missing definition and renew its TTL. Redis
			// may already hold a different definition for the same key.
			pipe.SetNX(ctx, key, body, expiry)
			pipe.Expire(ctx, key, expiry)
		} else {
			pipe.Set(ctx, key, body, expiry)
		}
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("write %d records to db %d: %w", len(values), db.Options().DB, err)
	}
	return nil
}
