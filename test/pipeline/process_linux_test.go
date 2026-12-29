package pipeline

import "syscall"

// A killed test runs no cleanup. The kernel ends its programs then.
func init() {
	endWithTest = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
}
