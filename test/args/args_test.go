// Package args_test runs the programs that parse a command line with an argument
// that is not a flag.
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
	bin := t.TempDir()
	build := exec.Command("go", "build", "-buildvcs=false", "-o", bin, "./cmd/...", "./labs/...")
	build.Dir = filepath.Join("..", "..")
	out, err := build.CombinedOutput()
	require.NoError(t, err, "go build: %s", out)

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
			// The limit only ends a program that keeps running.
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()

			cmd := exec.CommandContext(ctx, filepath.Join(bin, program.Name()), "stray", "-after", "it")
			// An empty directory and no addresses keep a program that accepts
			// the argument away from a running broker and Redis.
			cmd.Dir = t.TempDir()
			cmd.Env = append(os.Environ(), "RABBITMQ_HOST=", "REDIS_ADDR=")
			out, err := cmd.CombinedOutput()

			assert.Error(t, err)
			assert.Contains(t, string(out), `unexpected argument "stray"`)
		})
	}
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
