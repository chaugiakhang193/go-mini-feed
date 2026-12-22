package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The files the binaries actually ship with must load cleanly.
func TestLoadRepoConfigs(t *testing.T) {
	app, err := LoadApp("../../configs/config.yaml")
	require.NoError(t, err)
	assert.Equal(t, "/lab", app.RabbitMQ.VHost)
	assert.Equal(t, 500*time.Millisecond, app.Gateway.ReadDeadline)
	assert.Equal(t, 16, app.Processor.Partitions)

	mc, err := LoadMulticast("../../configs/multicast/demo.yaml")
	require.NoError(t, err)
	assert.Equal(t, "demo", mc.Market)
	assert.Len(t, mc.Groups, 4)
}

// The dead letter policy finds the input queue by name. A renamed queue would
// lose its rejected messages without an error.
func TestRepoDefinitionsDeadLetterTheInputQueue(t *testing.T) {
	app, err := LoadApp("../../configs/config.yaml")
	require.NoError(t, err)
	data, err := os.ReadFile("../../deployments/rabbitmq/definitions.json")
	require.NoError(t, err)
	var defs struct {
		Exchanges []struct{ VHost, Name string }
		Bindings  []struct{ VHost, Source string }
		Policies  []struct {
			VHost, Pattern string
			Definition     map[string]any
		}
	}
	require.NoError(t, json.Unmarshal(data, &defs))

	var target any
	for _, p := range defs.Policies {
		if p.VHost == app.RabbitMQ.VHost && regexp.MustCompile(p.Pattern).MatchString(app.RabbitMQ.InputQueue) {
			target = p.Definition["dead-letter-exchange"]
		}
	}
	require.NotNil(t, target, "no policy for %s", app.RabbitMQ.InputQueue)
	require.Len(t, defs.Exchanges, 1)
	assert.Equal(t, target, defs.Exchanges[0].Name)
	require.Len(t, defs.Bindings, 1)
	assert.Equal(t, target, defs.Bindings[0].Source)
}

func TestMarketFromPath(t *testing.T) {
	tests := []struct{ path, want string }{
		{"configs/multicast/demo.yaml", "demo"},
		{"/etc/feed/multicast/odd_lot.yml", "odd_lot"},
		{"demo", "demo"},
		{filepath.Join("a", "b", "demo.test.yaml"), "demo.test"},
	}
	for _, tt := range tests {
		assert.Equal(t, tt.want, MarketFromPath(tt.path), tt.path)
	}
}

func writeFile(t *testing.T, name, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	require.NoError(t, os.WriteFile(path, []byte(content), 0o644))
	return path
}

func TestLoadMulticastRejectsUnknownKey(t *testing.T) {
	path := writeFile(t, "demo.yaml", `
groups:
  - name: price
    address: 239.255.10.2
    port: 46002
    raw_logs: true
    exchange: demo_all_raw
    routing_key: all
`)
	_, err := LoadMulticast(path)
	assert.ErrorContains(t, err, "field raw_logs not found")
}

// pool_size named a worker pool that the multiplexer does not have. A file
// that still sets it fails to load.
func TestLoadAppRejectsTheOldPoolSizeKey(t *testing.T) {
	path := writeFile(t, "config.yaml", `
multiplexer:
  enabled: true
  pool_size: 64
`)
	_, err := LoadApp(path)
	assert.ErrorContains(t, err, "line 4: field pool_size not found in type config.Multiplexer")
}

func TestLoadMulticastInvalidFileNameIsReported(t *testing.T) {
	path := writeFile(t, "Demo Market.yaml", `
groups:
  - name: price
    address: 239.255.10.2
    port: 46002
    raw_log: true
    exchange: demo_all_raw
    routing_key: all
`)
	_, err := LoadMulticast(path)
	assert.ErrorContains(t, err, `market "Demo Market"`)
}

func TestLoadRejectsContentAfterTheFirstDocument(t *testing.T) {
	valid, err := os.ReadFile("../../configs/config.yaml")
	require.NoError(t, err)

	tests := []struct {
		name    string
		trailer string
		wantErr string
	}{
		{
			name:    "second document",
			trailer: "---\nunknown_after_first_document: true\n",
			wantErr: "only one YAML document is allowed",
		},
		{
			name:    "empty second document",
			trailer: "---\n",
			wantErr: "only one YAML document is allowed",
		},
		{
			name:    "broken second document",
			trailer: "---\nkey: [unclosed\n",
			wantErr: "decode",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := writeFile(t, "config.yaml", string(valid)+tt.trailer)
			_, err := LoadApp(path)
			assert.ErrorContains(t, err, tt.wantErr)
		})
	}
}

func TestLoadEmptyFile(t *testing.T) {
	_, err := LoadApp(writeFile(t, "config.yaml", ""))
	assert.ErrorContains(t, err, "file is empty")
}

func TestLoadMissingFile(t *testing.T) {
	_, err := LoadApp(filepath.Join(t.TempDir(), "nope.yaml"))
	assert.ErrorIs(t, err, os.ErrNotExist)
}
