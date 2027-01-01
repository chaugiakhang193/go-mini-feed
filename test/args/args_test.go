// Package args_test runs the programs with a command line they have to refuse.
package args_test

import (
	"context"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// withoutFlags names the programs that read no command line.
var withoutFlags = map[string]bool{"unroutable": true}

// The flag package stops at the first argument that is not a flag. A program
// that went on would drop that argument and every flag behind it.
func TestProgramsRefuseAnArgumentThatIsNotAFlag(t *testing.T) {
	readSources(t, "../../cmd", "../../labs", "../../internal/cli")
	bin := build(t, "./cmd/...", "./labs/...")
	programs, err := os.ReadDir(bin)
	require.NoError(t, err)
	require.NotEmpty(t, programs)

	for _, program := range programs {
		name := strings.TrimSuffix(program.Name(), ".exe")
		if withoutFlags[name] {
			continue
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			out, err := run(t, filepath.Join(bin, program.Name()), "stray", "-after", "it")

			assert.Error(t, err)
			assert.Contains(t, out, `unexpected argument "stray"`)
		})
	}
}

// amqp091-go sends the lower 16 bits of a prefetch count. 65536 would become 0,
// which is no limit.
func TestLabsRefuseAPrefetchThatDoesNotFitTheProtocol(t *testing.T) {
	readSources(t, "../../labs/rabbitmq", "../../internal")
	bin := build(t, "./labs/rabbitmq/keyorder", "./labs/rabbitmq/poison")
	tests := []struct {
		program, prefetch, want string
	}{
		{"keyorder", "0", "-prefetch must be 1 to 65535, got 0"},
		{"keyorder", "65536", "-prefetch must be 1 to 65535, got 65536"},
		{"poison", "-1", "-prefetch must be 0 to 65535, got -1"},
		{"poison", "65536", "-prefetch must be 0 to 65535, got 65536"},
	}
	for _, tt := range tests {
		t.Run(tt.program+" "+tt.prefetch, func(t *testing.T) {
			t.Parallel()

			out, err := run(t, filepath.Join(bin, tt.program), "-prefetch", tt.prefetch)

			assert.Error(t, err)
			assert.Contains(t, out, tt.want)
		})
	}
}

// build compiles packages into a new directory and returns it.
func build(t *testing.T, packages ...string) string {
	t.Helper()
	bin := t.TempDir()
	cmd := exec.Command("go", append([]string{"build", "-buildvcs=false", "-o", bin + string(filepath.Separator)}, packages...)...)
	cmd.Dir = filepath.Join("..", "..")
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "go build: %s", out)
	return bin
}

// run returns the output of program. An empty directory and no addresses keep a
// program that accepts args away from a running broker and Redis.
func run(t *testing.T, program string, args ...string) (string, error) {
	t.Helper()
	// The limit only ends a program that keeps running.
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, program, args...)
	cmd.Dir = t.TempDir()
	cmd.Env = append(os.Environ(), "RABBITMQ_HOST=", "REDIS_ADDR=")
	out, err := cmd.CombinedOutput()
	return string(out), err
}

// readSources reads the files of dirs. The go command keys a cached test result
// on the files that the test process reads, and go build runs in a process of
// its own. A change to a program would otherwise leave the old result in place.
func readSources(t *testing.T, dirs ...string) {
	t.Helper()
	for _, dir := range dirs {
		err := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
			if err != nil || entry.IsDir() {
				return err
			}
			_, err = os.ReadFile(path)
			return err
		})
		require.NoError(t, err)
	}
}
