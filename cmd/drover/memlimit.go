package main

import (
	"log/slog"
	"os"
	"runtime/debug"
	"strconv"
	"strings"
)

// cgroupMemoryMax is the cgroup v2 file with the memory limit of the
// container.
const cgroupMemoryMax = "/sys/fs/cgroup/memory.max"

// setMemoryLimit gives the Go runtime a soft memory limit of 90 percent of
// the memory limit of the container. The Go runtime does not read the limit
// of the cgroup. Without a soft limit, the heap can grow until the kernel
// kills the container. When GOMEMLIMIT is set, the Go runtime uses that
// value, and setMemoryLimit does not change it.
func setMemoryLimit(logger *slog.Logger) {
	limit, ok := softMemoryLimit(cgroupMemoryMax, os.Getenv)
	if !ok {
		return
	}
	debug.SetMemoryLimit(limit)
	logger.Info("set the soft memory limit of the Go runtime", "limit_bytes", limit)
}

// softMemoryLimit returns 90 percent of the memory limit in the file at path.
// It reports false when GOMEMLIMIT is set, and when the file does not contain
// a limit.
func softMemoryLimit(path string, getenv func(string) string) (int64, bool) {
	if getenv("GOMEMLIMIT") != "" {
		return 0, false
	}
	limit, ok := readMemoryMax(path)
	if !ok {
		return 0, false
	}
	return limit / 10 * 9, true
}

// readMemoryMax returns the number in the cgroup v2 file memory.max at path.
// It reports false for the value max, which means no limit. It also reports
// false for a file that does not exist, for example under cgroup v1, and for
// a value that is not a positive number.
func readMemoryMax(path string) (int64, bool) {
	data, err := os.ReadFile(path)
	if err != nil {
		return 0, false
	}
	limit, err := strconv.ParseInt(strings.TrimSpace(string(data)), 10, 64)
	if err != nil || limit <= 0 {
		return 0, false
	}
	return limit, true
}
