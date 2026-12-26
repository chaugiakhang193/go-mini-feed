package racetraps

import (
	"os"
	"os/exec"
	"testing"

	"github.com/stretchr/testify/assert"
)

const (
	workers = 8
	lines   = 20000

	// childEnv selects the test that races on purpose. It runs in a process
	// of its own, since the race detector makes the whole process fail.
	childEnv = "RACETRAPS_CHILD"
)

func TestLocalLinesStayIntact(t *testing.T) {
	assert.Zero(t, wrongLines(localLogger{}, workers, lines))
}

func TestSharedLineIsADataRace(t *testing.T) {
	if os.Getenv(childEnv) != "" {
		t.Logf("%d of %d lines are wrong", wrongLines(newScratchLogger(), workers, lines), workers*lines)
		return
	}

	child := exec.Command(os.Args[0], "-test.run=^TestSharedLineIsADataRace$", "-test.v")
	child.Env = append(os.Environ(), childEnv+"=1")
	output, err := child.CombinedOutput()
	t.Logf("%s", output)

	if raceEnabled {
		assert.Error(t, err)
		assert.Contains(t, string(output), "WARNING: DATA RACE")
		assert.Contains(t, string(output), "(*scratchLogger).log")
		return
	}
	// The number of wrong lines depends on the timing and can be zero.
	assert.NoError(t, err)
}
