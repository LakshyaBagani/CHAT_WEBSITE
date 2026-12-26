package evidence

import (
	"errors"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func write(t *testing.T, dir string, n int) string {
	t.Helper()
	w, err := NewWriter(dir, 7, 3)
	if err != nil {
		t.Fatal(err)
	}
	var g sync.WaitGroup
	for part := range 4 {
		g.Go(func() {
			for i := part; i < n; i += 4 {
				w.Add(Record{Kind: Received, Flags: CatchUp, Tries: 2, Stage: 9, User: uint32(i), Other: 5, Seq: 6, Prev: 7, Group: 8, Due: -1, At: 1 << 50, Extra: 11})
			}
		})
	}
	g.Wait()
	if s, err := w.Close(); err != nil || s != (Summary{3, 1, int64(n)}) {
		t.Fatalf("closed with %+v, %v", s, err)
	}
	return filepath.Join(dir, Name(3, 0))
}

func TestWriteAndRead(t *testing.T) {
	const n = 3*perBlock + 17
	path := write(t, t.TempDir(), n)
	seen := map[uint32]bool{}
	worker, number, records, err := ReadFile(path, 7, func(r Record) error {
		seen[r.User] = true
		r.User = 0
		if r != (Record{Kind: Received, Flags: CatchUp, Tries: 2, Stage: 9, Other: 5, Seq: 6, Prev: 7, Group: 8, Due: -1, At: 1 << 50, Extra: 11}) {
			t.Fatalf("read %+v", r)
		}
		return nil
	})
	if err != nil || worker != 3 || number != 0 || records != n || len(seen) != n {
		t.Errorf("read %d records, %d different, of worker %d: %v", records, len(seen), worker, err)
	}
}

func TestDamageIsFound(t *testing.T) {
	path := write(t, t.TempDir(), 2*perBlock+1)
	good, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	flipped := append([]byte(nil), good...)
	flipped[len(flipped)/2] ^= 1
	for name, content := range map[string][]byte{
		"cut in a block":   good[:len(good)/2],
		"without its end":  good[:len(good)-16],
		"longer":           append(append([]byte(nil), good...), 0),
		"changed":          flipped,
		"empty":            nil,
		"nothing but head": good[:headerSize],
	} {
		if err := os.WriteFile(path, content, 0o600); err != nil {
			t.Fatal(err)
		}
		if _, _, _, err := ReadFile(path, 7, func(Record) error { return nil }); !errors.Is(err, ErrDamaged) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if err := os.WriteFile(path, good, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := ReadFile(path, 8, func(Record) error { return nil }); !errors.Is(err, ErrDamaged) {
		t.Errorf("a file of another run: %v", err)
	}
}

func TestLateRecordIsAnError(t *testing.T) {
	w, err := NewWriter(t.TempDir(), 1, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Close(); err != nil {
		t.Fatal(err)
	}
	w.Add(Record{Kind: Ack})
	if _, err := w.Close(); err == nil {
		t.Error("a record that was not written is not reported")
	}
}

// Whoever waits for room must not keep the goroutine that writes from saying
// that the disk has failed.
func TestDiskThatStallsAndThenFails(t *testing.T) {
	w, err := NewWriter(t.TempDir(), 1, 0)
	if err != nil {
		t.Fatal(err)
	}
	out, in, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	_ = w.file.Close()
	w.file = in // takes some blocks, and then no more

	ended := make(chan error)
	go func() {
		for range (waitingBlocks + 10) * perBlock {
			w.Add(Record{Kind: Ack, Extra: rand.Int64()})
		}
		_, err := w.Close()
		ended <- err
	}()
	for len(w.full) < cap(w.full) {
		time.Sleep(time.Millisecond)
	}
	_ = out.Close()
	select {
	case err := <-ended:
		if err == nil {
			t.Error("the broken disk is not reported")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("everything stands still")
	}
}
