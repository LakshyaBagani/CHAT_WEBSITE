//go:build capacity

package worker

import (
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"testing"
)

// profile starts a profile of the processors, if one is wanted. The function that
// comes back ends it, and writes one of the memory.
func profile(t *testing.T) (stop func()) {
	t.Helper()
	if *profiles == "" {
		return func() {}
	}
	create := func(name string) *os.File {
		f, err := os.Create(filepath.Join(*profiles, name))
		if err != nil {
			t.Fatal(err)
		}
		return f
	}
	cpu := create("cpu.pprof")
	if err := pprof.StartCPUProfile(cpu); err != nil {
		t.Fatal(err)
	}
	return func() {
		pprof.StopCPUProfile()
		_ = cpu.Close()
		runtime.GC()
		heap := create("heap.pprof")
		defer func() { _ = heap.Close() }()
		if err := pprof.WriteHeapProfile(heap); err != nil {
			t.Error(err)
		}
	}
}
