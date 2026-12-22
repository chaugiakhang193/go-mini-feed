package fix

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseTime(t *testing.T) {
	tests := []struct {
		value string
		want  time.Time
	}{
		{"20260928-02:15:00.123", time.Date(2026, 9, 28, 2, 15, 0, 123_000_000, time.UTC)},
		{"20260928-23:59:59", time.Date(2026, 9, 28, 23, 59, 59, 0, time.UTC)},
	}
	for _, tt := range tests {
		got, err := ParseTime(tt.value)
		require.NoError(t, err, tt.value)
		assert.Equal(t, tt.want, got)
	}
}

func TestParseTimeRejects(t *testing.T) {
	for _, value := range []string{"", "02:15:00.123", "20260928", "2026-09-28T02:15:00Z", "20261328-02:15:00"} {
		_, err := ParseTime(value)
		assert.ErrorContains(t, err, "is not a FIX UTCTimestamp", value)
	}
}
