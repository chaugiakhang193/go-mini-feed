// Package cli reads the command line of the programs in this repository. They
// take flags and no other arguments.
package cli

import (
	"flag"
	"fmt"
)

// Parse parses the flags of flag.CommandLine and returns an error when an
// argument is left over. The flag package stops at the first argument that is
// not a flag, and it does not read the flags behind that argument.
func Parse() error {
	flag.Parse()
	if flag.NArg() > 0 {
		return fmt.Errorf("unexpected argument %q: only flags are accepted, and nothing after it was read", flag.Arg(0))
	}
	return nil
}
