package main

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseCPUTime(t *testing.T) {
	const stat = "4711 (a name) here) S 1 4711 4711 0 -1 4194304 900 0 0 0 250 50 0 0 20 0 9 0 100 0 0"

	used, err := parseCPUTime(stat)

	require.NoError(t, err)
	assert.Equal(t, 3*time.Second, used)
}

func TestParseCPUTimeRejectsAShortLine(t *testing.T) {
	_, err := parseCPUTime("4711 (name) S 1")

	assert.Error(t, err)
}
