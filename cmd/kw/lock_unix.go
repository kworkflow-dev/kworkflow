//go:build unix

package main

import (
	"errors"
	"fmt"
	"os"
	"syscall"
)

// lock waits until no other program holds f. Closing f ends it.
func lock(f *os.File) error {
	for {
		err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX)
		if err == nil {
			return nil
		}
		if !errors.Is(err, syscall.EINTR) {
			return fmt.Errorf("lock %s: %w", f.Name(), err)
		}
	}
}
