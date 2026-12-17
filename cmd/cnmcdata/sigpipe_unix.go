//go:build unix

package main

import (
	"os/signal"
	"syscall"
)

// ignoreSIGPIPE converts broken stdout pipe writes into EPIPE errors
// so the CLI exits cleanly with exit code 1 instead of dying on signal 13.
func ignoreSIGPIPE() {
	signal.Ignore(syscall.SIGPIPE)
}
