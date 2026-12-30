package logger

import (
	"bytes"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/chaugiakhang193/go-mini-feed/internal/multicast"
)

// captureLog sends the standard logger to a buffer for the rest of the test.
// The buffer may be read once the writer goroutine has exited or waits in a
// synctest bubble.
func captureLog(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	log.SetOutput(&buf)
	t.Cleanup(func() { log.SetOutput(os.Stderr) })
	return &buf
}

func packet(group, at string, data string) multicast.Packet {
	ts, err := time.Parse(time.RFC3339Nano, at)
	if err != nil {
		panic(err)
	}
	return multicast.Packet{Group: group, ReceivedAt: ts, Data: []byte(data)}
}

func readLines(t *testing.T, path string) []string {
	t.Helper()
	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	return strings.SplitAfter(strings.TrimSuffix(string(raw), "\n"), "\n")
}

func TestRawFilesFollowTheReceiveDateAndKeepBytes(t *testing.T) {
	dir := t.TempDir()
	payload := "8=FIX.4.4\x019=5\x01\n"
	r := NewRaw(dir, "demo", 8)

	require.True(t, r.Record(packet("price", "2026-11-21T23:59:59.9Z", payload)))
	require.True(t, r.Record(packet("price", "2026-11-22T00:00:00.1Z", payload)))
	require.NoError(t, r.Close())

	before, err := os.ReadFile(filepath.Join(dir, "2026-11-21", "demo", "price.raw"))
	require.NoError(t, err)
	after, err := os.ReadFile(filepath.Join(dir, "2026-11-22", "demo", "price.raw"))
	require.NoError(t, err)
	// The length field counts every payload byte, SOH and the trailing LF
	// included. A reader can split the file without scanning for line ends.
	assert.Equal(t, "2026-11-21T23:59:59.9Z 15 "+payload+"\n", string(before))
	assert.Equal(t, "2026-11-22T00:00:00.1Z 15 "+payload+"\n", string(after))
}

func TestRawRecordDropsWhenTheQueueIsFull(t *testing.T) {
	logs := captureLog(t)
	dir := t.TempDir()
	gate := make(chan struct{})
	release := sync.OnceFunc(func() { close(gate) })
	t.Cleanup(release)
	r := newRaw(dir, "demo", 2)
	go r.run(gate)

	results := make(chan []bool, 1)
	go func() {
		var got []bool
		for i := range 3 {
			got = append(got, r.Record(packet("price", "2026-11-21T09:00:00Z", string(rune('a'+i)))))
		}
		results <- got
	}()
	select {
	case got := <-results:
		assert.Equal(t, []bool{true, true, false}, got)
	case <-time.After(time.Second):
		require.FailNow(t, "Record blocked on a full queue")
	}
	assert.Equal(t, uint64(1), r.Dropped())

	release()
	require.NoError(t, r.Close())
	assert.Len(t, readLines(t, filepath.Join(dir, "2026-11-21", "demo", "price.raw")), 2)
	assert.Contains(t, logs.String(), "op=raw_log_dropped count=1 total=1")
}

func TestRawCloseWritesEverythingQueued(t *testing.T) {
	dir := t.TempDir()
	r := NewRaw(dir, "demo", 128)

	for range 100 {
		require.True(t, r.Record(packet("price", "2026-11-21T09:00:00Z", "x")))
	}
	require.NoError(t, r.Close())

	assert.Len(t, readLines(t, filepath.Join(dir, "2026-11-21", "demo", "price.raw")), 100)
	assert.Zero(t, r.Dropped())
}

func TestRawReportsAFailingFileOnce(t *testing.T) {
	logs := captureLog(t)
	// A regular file where the date directory should go makes every open fail.
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "2026-11-21"), nil, 0o644))
	r := NewRaw(dir, "demo", 8)

	for range 3 {
		require.True(t, r.Record(packet("price", "2026-11-21T09:00:00Z", "x")))
	}
	assert.ErrorIs(t, r.Close(), ErrWrite)

	assert.Equal(t, 1, strings.Count(logs.String(), "op=raw_log_write_failed"))
	assert.Contains(t, logs.String(), "price.raw")
}

func TestRawLogsAFlushErrorOnceAndFailsClose(t *testing.T) {
	if _, err := os.Stat("/dev/full"); err != nil {
		t.Skipf("no /dev/full: %v", err)
	}
	logs := captureLog(t)
	dir := t.TempDir()
	groupDir := filepath.Join(dir, "2026-11-21", "demo")
	require.NoError(t, os.MkdirAll(groupDir, 0o755))
	require.NoError(t, os.Symlink("/dev/full", filepath.Join(groupDir, "price.raw")))
	r := NewRaw(dir, "demo", 8)

	// The payload is larger than the 4096-byte bufio buffer. The write reaches
	// the file at once and fails with ENOSPC.
	require.True(t, r.Record(packet("price", "2026-11-21T09:00:00Z", strings.Repeat("x", 5000))))
	err := r.Close()

	require.ErrorIs(t, err, ErrWrite)
	assert.NotContains(t, err.Error(), "no space left")
	assert.Equal(t, 1, strings.Count(logs.String(), "op=raw_log_write_failed"))
}

func TestRawLogsAFlushErrorOnCloseOnce(t *testing.T) {
	if _, err := os.Stat("/dev/full"); err != nil {
		t.Skipf("no /dev/full: %v", err)
	}
	logs := captureLog(t)
	dir := t.TempDir()
	groupDir := filepath.Join(dir, "2026-11-21", "demo")
	require.NoError(t, os.MkdirAll(groupDir, 0o755))
	require.NoError(t, os.Symlink("/dev/full", filepath.Join(groupDir, "price.raw")))
	r := NewRaw(dir, "demo", 8)

	// The payload fits in the 4096-byte bufio buffer. Write never touches the
	// file. Close comes before the flush interval. The flush in closeFiles is
	// the only place the ENOSPC can show up.
	require.True(t, r.Record(packet("price", "2026-11-21T09:00:00Z", "0123456789")))
	err := r.Close()

	require.ErrorIs(t, err, ErrWrite)
	assert.Equal(t, 1, strings.Count(logs.String(), "op=raw_log_write_failed"))
}

// disk makes the files of a Raw share a limited number of free bytes. A write
// that does not fit stores what it can, the way a full disk does.
type disk struct {
	free  int
	opens int
}

type diskFile struct {
	file
	disk *disk
}

func (d *disk) open(path string) (file, error) {
	d.opens++
	f, err := openAppend(path)
	if err != nil {
		return nil, err
	}
	return diskFile{f, d}, nil
}

func (f diskFile) Write(b []byte) (int, error) {
	n, err := f.file.Write(b[:min(len(b), f.disk.free)])
	f.disk.free -= n
	if err == nil && n < len(b) {
		err = syscall.ENOSPC
	}
	return n, err
}

// startOn starts a Raw that writes to d.
func startOn(d *disk, dir string) *Raw {
	r := newRaw(dir, "demo", 1024)
	r.openFile = d.open
	go r.run(nil)
	return r
}

// pass lets d go by on the clock of the bubble and waits for the writer.
func pass(d time.Duration) {
	time.Sleep(d)
	synctest.Wait()
}

func TestRawGoesOnWhenTheDiskHasRoomAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := captureLog(t)
		dir := t.TempDir()
		path := filepath.Join(dir, "2026-11-21", "demo", "price.raw")
		d := &disk{free: 1 << 20}
		r := startOn(d, dir)
		record := func(data string) {
			t.Helper()
			require.True(t, r.Record(packet("price", "2026-11-21T09:00:00Z", data)))
		}

		record("one")
		pass(flushInterval)
		// The second line stops after its first ten bytes.
		d.free = 10
		record("two")
		pass(flushInterval)
		assert.Equal(t, []string{"2026-11-21T09:00:00Z 3 one"}, readLines(t, path), "no unfinished line is left")

		d.free = 1 << 20
		record("three")
		pass(flushInterval)
		assert.Equal(t, uint64(2), r.Lost(), "the file is left alone until the retry")

		pass(retryInterval)
		record("four")
		pass(flushInterval)
		record("five")
		err := r.Close()

		require.ErrorIs(t, err, ErrWrite)
		assert.ErrorContains(t, err, "1 file(s), 2 packet(s) lost")
		assert.Equal(t, []string{
			"2026-11-21T09:00:00Z 3 one\n",
			"2026-11-21T09:00:00Z 4 four\n",
			"2026-11-21T09:00:00Z 4 five",
		}, readLines(t, path))
		assert.Equal(t, uint64(2), r.Lost())
		assert.Zero(t, r.Dropped())
		assert.Equal(t, 1, strings.Count(logs.String(), "op=raw_log_write_failed"))
		assert.Contains(t, logs.String(), "op=raw_log_resumed file="+path+" lost=2\n")
		assert.NotContains(t, logs.String(), "op=raw_log_incomplete")
	})
}

// A disk that stays full costs one try per interval and one log line.
func TestRawLeavesAFullDiskAlone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := captureLog(t)
		dir := t.TempDir()
		d := &disk{}
		r := startOn(d, dir)

		const packets = 600
		for range packets {
			require.True(t, r.Record(packet("price", "2026-11-21T09:00:00Z", "x")))
			pass(100 * time.Millisecond)
		}
		require.ErrorIs(t, r.Close(), ErrWrite)

		assert.Equal(t, uint64(packets), r.Lost())
		// A try takes up to a flush interval to fail, and the next one comes
		// retryInterval later.
		assert.InDelta(t, packets/10/6, d.opens, 2)
		assert.Equal(t, 1, strings.Count(logs.String(), "op=raw_log_write_failed"))
		assert.NotContains(t, logs.String(), "op=raw_log_resumed")
		assert.Contains(t, logs.String(), "op=raw_log_incomplete file="+filepath.Join(dir, "2026-11-21", "demo", "price.raw")+" lost=600\n")
	})
}

func TestRawStartsTheNextDayWithoutWaiting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := captureLog(t)
		dir := t.TempDir()
		d := &disk{}
		r := startOn(d, dir)

		require.True(t, r.Record(packet("price", "2026-11-21T23:59:59Z", "x")))
		pass(flushInterval)
		d.free = 1 << 20
		require.True(t, r.Record(packet("price", "2026-11-22T00:00:00Z", "x")))
		require.ErrorIs(t, r.Close(), ErrWrite)

		assert.Equal(t, []string{"2026-11-22T00:00:00Z 1 x"}, readLines(t, filepath.Join(dir, "2026-11-22", "demo", "price.raw")))
		assert.Contains(t, logs.String(), "op=raw_log_incomplete file="+filepath.Join(dir, "2026-11-21", "demo", "price.raw")+" lost=1\n")
	})
}

// Deleting the file is one way to make room. The kernel gives the ENOSPC here.
func TestRawCreatesADeletedFileAgain(t *testing.T) {
	if _, err := os.Stat("/dev/full"); err != nil {
		t.Skipf("no /dev/full: %v", err)
	}
	synctest.Test(t, func(t *testing.T) {
		logs := captureLog(t)
		dir := t.TempDir()
		path := filepath.Join(dir, "2026-11-21", "demo", "price.raw")
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
		require.NoError(t, os.Symlink("/dev/full", path))
		r := NewRaw(dir, "demo", 8)

		require.True(t, r.Record(packet("price", "2026-11-21T09:00:00Z", "one")))
		pass(flushInterval)
		require.Contains(t, logs.String(), "op=raw_log_write_failed")
		require.NoError(t, os.Remove(path))
		pass(retryInterval)
		require.True(t, r.Record(packet("price", "2026-11-21T09:00:00Z", "two")))
		require.ErrorIs(t, r.Close(), ErrWrite)

		assert.Equal(t, []string{"2026-11-21T09:00:00Z 3 two"}, readLines(t, path))
	})
}

func TestCutTakesOnlyTheTornBytes(t *testing.T) {
	tests := []struct {
		name   string
		change func(t *testing.T, path string)
		want   string
	}{
		{"same file", func(*testing.T, string) {}, "line\n"},
		{"another process has written", func(t *testing.T, path string) {
			f, err := openAppend(path)
			require.NoError(t, err)
			_, err = f.Write([]byte("other\n"))
			require.NoError(t, err)
			require.NoError(t, f.Close())
		}, "line\nliother\n"},
		{"file replaced", func(t *testing.T, path string) {
			require.NoError(t, os.Rename(path, path+".1"))
			require.NoError(t, os.WriteFile(path, []byte("other\n1"), 0o644))
		}, "other\n1"},
		{"file emptied", func(t *testing.T, path string) {
			require.NoError(t, os.Truncate(path, 0))
		}, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "price.raw")
			require.NoError(t, os.WriteFile(path, []byte("line\nli"), 0o644))
			failed, err := os.Stat(path)
			require.NoError(t, err)
			tt.change(t, path)

			o := &outage{torn: 2, failed: failed}
			require.NoError(t, o.cut(path))
			require.NoError(t, o.cut(path), "the second call has nothing to cut")

			raw, err := os.ReadFile(path)
			require.NoError(t, err)
			assert.Equal(t, tt.want, string(raw))
		})
	}

	gone := filepath.Join(t.TempDir(), "gone.raw")
	o := &outage{torn: 2}
	require.NoError(t, o.cut(gone))
	assert.Zero(t, o.torn)
	assert.NoFileExists(t, gone)
}

// The unfinished line cannot be cut off at once here. The writer does it
// before it adds the next line.
func TestRawCutsTheUnfinishedLineLater(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		captureLog(t)
		dir := t.TempDir()
		path := filepath.Join(dir, "2026-11-21", "demo", "price.raw")
		d := &disk{free: 1 << 20}
		r := startOn(d, dir)

		require.True(t, r.Record(packet("price", "2026-11-21T09:00:00Z", "one")))
		pass(flushInterval)
		// The open file can still be written. Truncating needs the permission.
		require.NoError(t, os.Chmod(path, 0o444))
		d.free = 10
		require.True(t, r.Record(packet("price", "2026-11-21T09:00:00Z", "two")))
		pass(flushInterval)
		require.NoError(t, os.Chmod(path, 0o644))
		d.free = 1 << 20
		pass(retryInterval)
		require.True(t, r.Record(packet("price", "2026-11-21T09:00:00Z", "three")))
		require.ErrorIs(t, r.Close(), ErrWrite)

		assert.Equal(t, []string{"2026-11-21T09:00:00Z 3 one\n", "2026-11-21T09:00:00Z 5 three"}, readLines(t, path))
	})
}
