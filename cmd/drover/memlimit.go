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

// The soft memory limit of each subcommand, in percent of the memory limit of
// the container. The soft limit counts the memory of the Go runtime, with the
// goroutine stacks. It does not count the memory that the kernel holds for
// the process, for example the buffers of the sockets.
const (
	// apiFilterMemoryPercent keeps 40 percent of the limit for the socket
	// buffers of api-filter. The service holds a socket for each client
	// watch and for each upstream watch.
	apiFilterMemoryPercent = 60
	// projectSyncMemoryPercent and rotateTokenMemoryPercent give most of the
	// limit to the Go runtime, because these subcommands hold few sockets.
	projectSyncMemoryPercent = 90
	rotateTokenMemoryPercent = 90
)

// setMemoryLimit gives the Go runtime a soft memory limit of percent of the
// memory limit of the container. The Go runtime does not read the limit of
// the cgroup. Without a soft limit, the heap can grow until the kernel kills
// the container. When GOMEMLIMIT is set, the Go runtime uses that value.
// setMemoryLimit then does not change it.
func setMemoryLimit(logger *slog.Logger, percent int64) {
	limit, ok := softMemoryLimit(cgroupMemoryMax, percent, os.Getenv)
	if !ok {
		return
	}
	debug.SetMemoryLimit(limit)
	logger.Info("set the soft memory limit of the Go runtime", "limit_bytes", limit)
}

// softMemoryLimit returns percent of the memory limit in the file at path.
// It reports false when GOMEMLIMIT is set, and when the file does not contain
// a limit.
func softMemoryLimit(path string, percent int64, getenv func(string) string) (int64, bool) {
	if getenv("GOMEMLIMIT") != "" {
		return 0, false
	}
	limit, ok := readMemoryMax(path)
	if !ok {
		return 0, false
	}
	return limit / 100 * percent, true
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
