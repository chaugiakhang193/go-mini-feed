package fix

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestScan(t *testing.T) {
	tests := []struct {
		name   string
		raw    string // | stands for SOH
		tag    int
		want   string
		wantOK bool
	}{
		{name: "in the middle", raw: "8=FIX.4.4|48=XX000000AAA9|22=4|", tag: 48, want: "XX000000AAA9", wantOK: true},
		{name: "first field", raw: "48=A|55=B|", tag: 48, want: "A", wantOK: true},
		{name: "last field", raw: "55=B|48=A|", tag: 48, want: "A", wantOK: true},
		{name: "a longer tag with the same ending is another tag", raw: "148=no|48=yes|", tag: 48, want: "yes", wantOK: true},
		{name: "a longer tag with the same beginning is another tag", raw: "480=no|48=yes|", tag: 48, want: "yes", wantOK: true},
		{name: "the text of a value is not a field", raw: "58=48=no|48=yes|", tag: 48, want: "yes", wantOK: true},
		{name: "the first of two", raw: "48=first|48=second|", tag: 48, want: "first", wantOK: true},
		{name: "a value may hold an equals sign", raw: "48=a=b|", tag: 48, want: "a=b", wantOK: true},
		{name: "missing", raw: "8=FIX.4.4|55=AAA|", tag: 48},
		{name: "only inside a longer tag", raw: "148=no|", tag: 48},
		{name: "cut off before its SOH", raw: "55=AAA|48=XX0000", tag: 48},
		{name: "tag without equals sign", raw: "48|55=AAA|", tag: 48},
		{name: "empty input", raw: "", tag: 48},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := Scan(wire(tt.raw), tt.tag)
			assert.Equal(t, tt.wantOK, ok)
			assert.Equal(t, tt.want, string(got))
		})
	}
}

// The value of a real packet is the one Decode returns.
func TestScanAgreesWithDecode(t *testing.T) {
	raw, err := Encode("X", orderBookBody())
	require.NoError(t, err)
	msg, err := Decode(raw)
	require.NoError(t, err)
	want, ok := msg.Get(TagSecurityID)
	require.True(t, ok)

	got, ok := Scan(raw, TagSecurityID)

	assert.True(t, ok)
	assert.Equal(t, want, string(got))
}

func TestScanDoesNotAllocate(t *testing.T) {
	raw, err := Encode("X", orderBookBody())
	require.NoError(t, err)

	allocs := testing.AllocsPerRun(100, func() { Scan(raw, TagSecurityID) })

	assert.Zero(t, allocs)
}

// FuzzScan compares Scan with Split. On input that Split accepts, both must
// find the same first field for a tag.
func FuzzScan(f *testing.F) {
	f.Add(bodyBytes(orderBookBody()), TagSecurityID)
	f.Add([]byte("148=no\x0148=yes\x01"), TagSecurityID)
	f.Add([]byte("58=48=no\x01"), TagSecurityID)

	f.Fuzz(func(t *testing.T, raw []byte, tag int) {
		fields, err := Split(raw)
		if err != nil || tag <= 0 {
			return
		}
		want, wantOK := lookup(fields, tag)

		got, ok := Scan(raw, tag)

		assert.Equal(t, wantOK, ok)
		assert.Equal(t, want, string(got))
	})
}

func BenchmarkScan(b *testing.B) {
	raw, err := Encode("X", orderBookBody())
	require.NoError(b, err)
	b.ReportAllocs()
	for b.Loop() {
		Scan(raw, TagSecurityID)
	}
}

func BenchmarkDecode(b *testing.B) {
	raw, err := Encode("X", orderBookBody())
	require.NoError(b, err)
	b.ReportAllocs()
	for b.Loop() {
		if _, err := Decode(raw); err != nil {
			b.Fatal(err)
		}
	}
}
