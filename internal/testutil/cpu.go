package testutil

import (
	"syscall"
	"time"
)

// CPUTime is the CPU time this process has used, user plus system. A test that bounds the
// work some code does reads it, because the wall clock also counts the time other
// processes on the machine take (TestCPUTime).
func CPUTime() time.Duration {
	var ru syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &ru)
	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano())
}
