// Package host reads how busy this machine and this process are.
package host

import (
	"bufio"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// CPU measures how much of all processors was in use since the last look.
type CPU struct {
	mu          sync.Mutex
	busy, total float64
	last        float64
}

// Used is a share from 0 to 1. On Linux it is that of the whole machine,
// elsewhere only that of this process. Looks that follow each other within a
// moment get the same answer.
func (c *CPU) Used() float64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	busy, total, ok := machine()
	if !ok {
		busy, total = process()
	}
	if total-c.total < 0.5 {
		return c.last
	}
	if c.total > 0 {
		c.last = min(max((busy-c.busy)/(total-c.total), 0), 1)
	}
	c.busy, c.total = busy, total
	return c.last
}

const ticksPerSecond = 100 // USER_HZ is 100 on every Linux that Go runs on

// machine reads the seconds of all processors since the start.
func machine() (busy, total float64, ok bool) {
	raw, err := os.ReadFile("/proc/stat")
	if err != nil {
		return 0, 0, false
	}
	line, _, _ := strings.Cut(string(raw), "\n")
	fields := strings.Fields(line)
	if len(fields) < 9 || fields[0] != "cpu" {
		return 0, 0, false
	}
	for i, f := range fields[1:9] {
		v, err := strconv.ParseFloat(f, 64)
		if err != nil {
			return 0, 0, false
		}
		total += v / ticksPerSecond
		if i != 3 && i != 4 { // idle and waiting for a disk
			busy += v / ticksPerSecond
		}
	}
	return busy, total, true
}

var started = time.Now()

func process() (busy, total float64) {
	var u syscall.Rusage
	if syscall.Getrusage(syscall.RUSAGE_SELF, &u) != nil {
		return 0, 0
	}
	busy = float64(u.Utime.Sec+u.Stime.Sec) + float64(u.Utime.Usec+u.Stime.Usec)/1e6
	return busy, time.Since(started).Seconds() * float64(runtime.NumCPU())
}

// Memory returns the used and the whole memory in bytes. Without /proc it is
// that of this process, and 0.
func Memory() (used, whole int64) {
	f, err := os.Open("/proc/meminfo")
	if err != nil {
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		return int64(m.Sys), 0
	}
	defer func() { _ = f.Close() }()
	values := map[string]int64{}
	for lines := bufio.NewScanner(f); lines.Scan(); {
		name, rest, _ := strings.Cut(lines.Text(), ":")
		kb, _ := strconv.ParseInt(strings.TrimSuffix(strings.TrimSpace(rest), " kB"), 10, 64)
		values[name] = kb << 10
	}
	return values["MemTotal"] - values["MemAvailable"], values["MemTotal"]
}

// Disk returns the used and the whole space of the disk that holds a path.
func Disk(path string) (used, whole int64) {
	var s syscall.Statfs_t
	if syscall.Statfs(path, &s) != nil {
		return 0, 0
	}
	size := int64(s.Bsize)
	return int64(s.Blocks-s.Bfree) * size, int64(s.Blocks-s.Bfree+s.Bavail) * size
}
