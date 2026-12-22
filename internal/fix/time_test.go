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

func TestParseTimeNear(t *testing.T) {
	date := func(day, hour, minute, second, ms int) time.Time {
		return time.Date(2026, 3, day, hour, minute, second, ms*int(time.Millisecond), time.UTC)
	}
	tests := []struct {
		name  string
		value string
		ref   time.Time
		want  time.Time
	}{
		{"same second", "02:15:30.250", date(2, 2, 15, 30, 300), date(2, 2, 15, 30, 250)},
		{"without a fraction", "02:15:30", date(2, 2, 15, 31, 0), date(2, 2, 15, 30, 0)},
		{"a trade just before midnight, sent after it", "23:59:59.900", date(3, 0, 0, 0, 50), date(2, 23, 59, 59, 900)},
		{"a clock ahead of the sender across midnight", "00:00:00.050", date(2, 23, 59, 59, 900), date(3, 0, 0, 0, 50)},
		{"a reference in another zone", "18:30:00", date(2, 18, 30, 1, 0).In(time.FixedZone("UTC+7", 7*3600)), date(2, 18, 30, 0, 0)},
		{"a full timestamp keeps its date", "20250101-02:15:30", date(2, 2, 15, 30, 0), time.Date(2025, 1, 1, 2, 15, 30, 0, time.UTC)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ParseTimeNear(tt.value, tt.ref)

			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestParseTimeNearRejectsOtherText(t *testing.T) {
	for _, value := range []string{"", "24:00:00", "2:15", "20260302", "021530250"} {
		_, err := ParseTimeNear(value, time.Now())

		assert.ErrorContains(t, err, "neither", value)
	}
}
