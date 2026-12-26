// Package racetraps shows a data race in a log helper that goroutines share.
// The helper keeps the buffer of the unfinished line, and the lines of two
// goroutines end up in it at the same time.
package racetraps

import (
	"bytes"
	"fmt"
	"sync"
)

// lineSize is enough for every line of the experiment, so that no append
// moves a buffer.
const lineSize = 64

// scratchLogger keeps the buffer of the line under construction. Goroutines
// that share the logger overwrite the lines of each other.
type scratchLogger struct {
	scratch []byte
}

func newScratchLogger() *scratchLogger {
	return &scratchLogger{scratch: make([]byte, 0, lineSize)}
}

func (l *scratchLogger) log(partition, packet int, emit func([]byte)) {
	l.scratch = appendLine(l.scratch[:0], partition, packet)
	emit(l.scratch)
}

// localLogger uses a buffer of its own for every line and has no state to
// share.
type localLogger struct{}

func (localLogger) log(partition, packet int, emit func([]byte)) {
	emit(appendLine(make([]byte, 0, lineSize), partition, packet))
}

func appendLine(buf []byte, partition, packet int) []byte {
	return fmt.Appendf(buf, "partition=%d packet=%d", partition, packet)
}

type logger interface {
	log(partition, packet int, emit func([]byte))
}

// wrongLines lets workers log lines through l at the same time and counts the
// lines that differ from what their worker passed in.
func wrongLines(l logger, workers, lines int) int {
	wrong := make([]int, workers)
	var running sync.WaitGroup
	for w := range workers {
		running.Go(func() {
			want := appendLine(nil, w, w)
			for range lines {
				l.log(w, w, func(got []byte) {
					if !bytes.Equal(got, want) {
						wrong[w]++
					}
				})
			}
		})
	}
	running.Wait()
	total := 0
	for _, n := range wrong {
		total += n
	}
	return total
}
