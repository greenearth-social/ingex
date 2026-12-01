package common

import (
	"bufio"
	"context"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime/metrics"
	"strconv"
	"strings"
	"time"
)

// MemorySample is one reading of where a process's memory is going.
//
// On Cloud Run the container's memory limit covers more than the Go heap:
// files written to disk (including the temp dir) live in an in-memory
// filesystem, and memory allocated outside the Go runtime (modernc's SQLite
// allocator, for one) never shows up in Go's own accounting. GOMEMLIMIT only
// sees the Go runtime's share, so a sample records each piece separately.
type MemorySample struct {
	// GoTotalBytes is memory the Go runtime has mapped and not returned to
	// the OS: heap, stacks, and runtime metadata. GOMEMLIMIT bounds this.
	GoTotalBytes uint64
	// GoHeapObjectsBytes is heap held by objects, live or not yet swept.
	GoHeapObjectsBytes uint64
	// GoHeapGoalBytes is the heap size the GC is aiming for this cycle.
	GoHeapGoalBytes uint64
	Goroutines      uint64
	// ProcessRSSBytes is the process's resident set (VmRSS), or -1 when
	// /proc is unavailable. RSS above GoTotalBytes is memory allocated
	// outside the Go runtime.
	ProcessRSSBytes int64
	// CgroupBytes is the container's memory usage as its cgroup reports it,
	// or -1 when no cgroup memory file is readable.
	CgroupBytes int64
	// TempDirBytes is the total size of regular files under the temp dir.
	TempDirBytes int64
}

var memorySampleMetrics = []string{
	"/memory/classes/total:bytes",
	"/memory/classes/heap/released:bytes",
	"/memory/classes/heap/objects:bytes",
	"/gc/heap/goal:bytes",
	"/sched/goroutines:goroutines",
}

// cgroupMemoryFiles are tried in order: cgroup v2, then v1.
var cgroupMemoryFiles = []string{
	"/sys/fs/cgroup/memory.current",
	"/sys/fs/cgroup/memory/memory.usage_in_bytes",
}

// ReadMemorySample takes a sample, measuring files under tempDir.
func ReadMemorySample(tempDir string) MemorySample {
	samples := make([]metrics.Sample, len(memorySampleMetrics))
	for i, name := range memorySampleMetrics {
		samples[i].Name = name
	}
	metrics.Read(samples)
	value := func(i int) uint64 {
		if samples[i].Value.Kind() != metrics.KindUint64 {
			return 0
		}
		return samples[i].Value.Uint64()
	}

	return MemorySample{
		GoTotalBytes:       value(0) - value(1),
		GoHeapObjectsBytes: value(2),
		GoHeapGoalBytes:    value(3),
		Goroutines:         value(4),
		ProcessRSSBytes:    readProcessRSS("/proc/self/status"),
		CgroupBytes:        readCgroupMemory(cgroupMemoryFiles),
		TempDirBytes:       dirSize(tempDir),
	}
}

func readProcessRSS(statusPath string) int64 {
	f, err := os.Open(statusPath) // nolint:gosec // G304: fixed /proc path
	if err != nil {
		return -1
	}
	defer func() { _ = f.Close() }()

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		// "VmRSS:     123456 kB"
		fields := strings.Fields(scanner.Text())
		if len(fields) >= 2 && fields[0] == "VmRSS:" {
			kb, err := strconv.ParseInt(fields[1], 10, 64)
			if err != nil {
				return -1
			}
			return kb * 1024
		}
	}
	return -1
}

func readCgroupMemory(paths []string) int64 {
	for _, path := range paths {
		data, err := os.ReadFile(path) // nolint:gosec // G304: fixed cgroup paths
		if err != nil {
			continue
		}
		n, err := strconv.ParseInt(strings.TrimSpace(string(data)), 10, 64)
		if err == nil {
			return n
		}
	}
	return -1
}

func dirSize(dir string) int64 {
	var total int64
	_ = filepath.WalkDir(dir, func(_ string, d fs.DirEntry, err error) error {
		if err != nil {
			// Files come and go under a shared temp dir; skip what vanished.
			return nil
		}
		if d.Type().IsRegular() {
			if info, err := d.Info(); err == nil {
				total += info.Size()
			}
		}
		return nil
	})
	return total
}

// Record logs the sample as one line and emits each field as a gauge.
// detail, if non-empty, is appended to the log line.
func (s MemorySample) Record(logger *IngestLogger, detail string) {
	line := fmt.Sprintf("Memory: go_total=%s heap_objects=%s heap_goal=%s rss=%s cgroup=%s tmp=%s goroutines=%d",
		formatMiB(int64(s.GoTotalBytes)), formatMiB(int64(s.GoHeapObjectsBytes)), formatMiB(int64(s.GoHeapGoalBytes)), // nolint:gosec // G115: memory sizes fit in int64
		formatMiB(s.ProcessRSSBytes), formatMiB(s.CgroupBytes), formatMiB(s.TempDirBytes), s.Goroutines)
	if detail != "" {
		line += " " + detail
	}
	logger.Info("%s", line)

	logger.Metric("memory.go_total_bytes_gauge", float64(s.GoTotalBytes))
	logger.Metric("memory.go_heap_objects_bytes_gauge", float64(s.GoHeapObjectsBytes))
	logger.Metric("memory.go_heap_goal_bytes_gauge", float64(s.GoHeapGoalBytes))
	logger.Metric("memory.goroutines_gauge", float64(s.Goroutines))
	logger.Metric("memory.tmp_bytes_gauge", float64(s.TempDirBytes))
	if s.ProcessRSSBytes >= 0 {
		logger.Metric("memory.process_rss_bytes_gauge", float64(s.ProcessRSSBytes))
	}
	if s.CgroupBytes >= 0 {
		logger.Metric("memory.cgroup_bytes_gauge", float64(s.CgroupBytes))
	}
}

// formatMiB renders a byte count as MiB, or "n/a" for the -1 sentinel.
func formatMiB(bytes int64) string {
	if bytes < 0 {
		return "n/a"
	}
	return fmt.Sprintf("%dMiB", bytes/(1<<20))
}

// StartMemorySampler records a MemorySample every interval until ctx is done.
// detail, if non-nil, is called on each tick for extra context to append to
// the log line (queue depths and the like).
func StartMemorySampler(ctx context.Context, logger *IngestLogger, interval time.Duration, detail func() string) {
	tempDir := os.TempDir()
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				extra := ""
				if detail != nil {
					extra = detail()
				}
				ReadMemorySample(tempDir).Record(logger, extra)
			}
		}
	}()
}
