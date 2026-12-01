package common

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestReadMemorySampleMeasuresTempDir(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "a.db"), make([]byte, 3000), 0o600); err != nil {
		t.Fatal(err)
	}
	nested := filepath.Join(dir, "ingest-s3-1")
	if err := os.Mkdir(nested, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(nested, "b.db"), make([]byte, 2000), 0o600); err != nil {
		t.Fatal(err)
	}

	s := ReadMemorySample(dir)

	if s.TempDirBytes != 5000 {
		t.Errorf("TempDirBytes = %d, want 5000", s.TempDirBytes)
	}
	if s.GoTotalBytes == 0 || s.GoHeapObjectsBytes == 0 || s.GoHeapGoalBytes == 0 {
		t.Errorf("Go runtime fields should be nonzero: %+v", s)
	}
	if s.Goroutines == 0 {
		t.Error("Goroutines should be nonzero")
	}
}

func TestReadMemorySampleMissingTempDir(t *testing.T) {
	s := ReadMemorySample(filepath.Join(t.TempDir(), "missing"))
	if s.TempDirBytes != 0 {
		t.Errorf("TempDirBytes = %d, want 0", s.TempDirBytes)
	}
}

func TestReadProcessRSS(t *testing.T) {
	path := filepath.Join(t.TempDir(), "status")
	status := "Name:\tingest\nVmPeak:\t  900 kB\nVmRSS:\t  2048 kB\nThreads:\t9\n"
	if err := os.WriteFile(path, []byte(status), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := readProcessRSS(path); got != 2048*1024 {
		t.Errorf("readProcessRSS = %d, want %d", got, 2048*1024)
	}
	if got := readProcessRSS(filepath.Join(t.TempDir(), "missing")); got != -1 {
		t.Errorf("readProcessRSS(missing) = %d, want -1", got)
	}
}

func TestReadCgroupMemoryFallsBack(t *testing.T) {
	dir := t.TempDir()
	v1 := filepath.Join(dir, "memory.usage_in_bytes")
	if err := os.WriteFile(v1, []byte("123456\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := readCgroupMemory([]string{filepath.Join(dir, "memory.current"), v1}); got != 123456 {
		t.Errorf("readCgroupMemory = %d, want 123456", got)
	}
	if got := readCgroupMemory([]string{filepath.Join(dir, "memory.current")}); got != -1 {
		t.Errorf("readCgroupMemory(missing) = %d, want -1", got)
	}
}

func TestMemorySampleRecord(t *testing.T) {
	var buf bytes.Buffer
	logger := NewLogger(true)
	logger.SetOutput(&buf)
	mc := newMockMetricCollector()
	logger.SetMetricCollector(mc)

	MemorySample{
		GoTotalBytes:       300 << 20,
		GoHeapObjectsBytes: 200 << 20,
		GoHeapGoalBytes:    400 << 20,
		Goroutines:         42,
		ProcessRSSBytes:    500 << 20,
		CgroupBytes:        -1,
		TempDirBytes:       130 << 20,
	}.Record(logger, "row_queue=7")

	line := buf.String()
	for _, want := range []string{"go_total=300MiB", "rss=500MiB", "cgroup=n/a", "tmp=130MiB", "goroutines=42", "row_queue=7"} {
		if !strings.Contains(line, want) {
			t.Errorf("log line missing %q: %s", want, line)
		}
	}
	if got := mc.getRecords("memory.tmp_bytes_gauge"); len(got) != 1 || got[0] != float64(130<<20) {
		t.Errorf("memory.tmp_bytes_gauge = %v", got)
	}
	if got := mc.getRecords("memory.cgroup_bytes_gauge"); len(got) != 0 {
		t.Errorf("unavailable cgroup reading should not be recorded, got %v", got)
	}
}
