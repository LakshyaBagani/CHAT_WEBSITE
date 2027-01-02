package control

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/repair"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/search"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/worker"
)

// entry is one line of JournalFile. It has only one of the parts below. What it
// says is on the disk before it takes effect, so another controller that plays all
// entries again knows at least as much as this one has done.
type entry struct {
	Time time.Time `json:"time"`

	Began  *began    `json:"began,omitempty"`
	Asked  *asked    `json:"asked,omitempty"`
	Placed *placing  `json:"placed,omitempty"`
	Sent   *sent     `json:"sent,omitempty"`
	Ended  *ended    `json:"ended,omitempty"`
	Marked *marked   `json:"marked,omitempty"`
	Looked *looked   `json:"looked,omitempty"`
	Repair *repaired `json:"repair,omitempty"`
	Halted *halted   `json:"halted,omitempty"`
	Loaded *loaded   `json:"loaded,omitempty"`
	Done   *done     `json:"done,omitempty"`
	Known  *known    `json:"known,omitempty"`
	Struck *strike   `json:"struck,omitempty"`
}

// began: a controller takes the run.
type began struct {
	Generation int `json:"generation"`
}

// asked is a question to the search, with its answer.
type asked struct {
	At   time.Duration `json:"at_ns"`
	Done []heard       `json:"done,omitempty"`
	Room search.Room   `json:"room"`
	Step search.Step   `json:"step"`
}

// heard is an outcome that the search was told.
type heard struct {
	search.Outcome

	Final bool `json:"final"` // made with all windows of the stage
}

// placing are stages that the workers will be told, before anybody was told.
type placing struct {
	Stages []worker.Command `json:"stages"`
	Until  time.Time        `json:"until,omitzero"` // the end of the stage before them
	Held   string           `json:"held,omitempty"` // what is repaired while they are played
}

// sent: all workers have a step that begins with this stage.
type sent struct {
	First int `json:"first"`
}

// ended is a stage that ends early. The workers learn it from the next one.
type ended struct {
	Stage int       `json:"stage"`
	Until time.Time `json:"until"`
	Why   string    `json:"why"`
	Fresh int       `json:"fresh"` // the first window of what comes after it
	Money string    `json:"money,omitempty"`
}

// marked is a mark of a stage.
type marked struct {
	Stage   int            `json:"stage"`
	Key     string         `json:"key"`
	Health  search.Health  `json:"health,omitempty"`
	Ceiling search.Ceiling `json:"ceiling,omitempty"`
	Why     string         `json:"why"`
	Last    time.Duration  `json:"last_ns"`
}

// looked is what the monitor said about the work that waits.
type looked struct {
	At        time.Duration `json:"at_ns"`
	Backlog   *float64      `json:"backlog,omitempty"`
	Oldest    *float64      `json:"oldest_s,omitempty"`
	Connected *float64      `json:"connected,omitempty"`
}

// repaired is a question to repair.State, with its answer. An order in it is sent
// after it was written, and so at most once.
type repaired struct {
	Input    repair.Input    `json:"input"`
	Decision repair.Decision `json:"decision"`
}

// halted: the load is taken away at once.
type halted struct {
	Why string `json:"why"`
}

// loaded: there is no more load.
type loaded struct {
	Stopped string `json:"stopped,omitempty"`
}

// done is one of the last steps that all workers have done.
type done struct {
	Step    string `json:"step"`
	Missing int    `json:"missing,omitempty"`
	OK      bool   `json:"ok"`
}

// known is what is found out once and then stays so.
type known struct {
	Fault  string `json:"fault,omitempty"`  // of the load tool
	Urgent string `json:"urgent,omitempty"` // why the run must end
	Poor   string `json:"poor,omitempty"`   // why no more load may be paid for
	Over   string `json:"over,omitempty"`   // the note about the money
}

// errPlayed says that two controllers want the same run.
var errPlayed = errors.New("another controller plays this run")

// journal is the open file. As long as it is open, nobody else can open it: also
// after a crash, the system gives the lock back.
type journal struct {
	generation int
	watch      func(e entry, written bool) // only for tests; before and after each entry

	mu sync.Mutex
	f  *os.File
}

// openJournal takes the run in a folder. It returns what other controllers have
// written, and why that is not complete, or "".
func openJournal(dir string) (j *journal, entries []entry, gap string, err error) {
	f, err := os.OpenFile(filepath.Join(dir, JournalFile), os.O_CREATE|os.O_APPEND|os.O_RDWR, 0o600)
	if err != nil {
		return nil, nil, "", fmt.Errorf("control: %w", err)
	}
	defer func() {
		if err != nil {
			_ = f.Close()
		}
	}()
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return nil, nil, "", fmt.Errorf("control: %s: %w: %w", dir, errPlayed, err)
	}
	raw, err := io.ReadAll(f)
	if err != nil {
		return nil, nil, "", fmt.Errorf("control: %w", err)
	}
	// What was cut in the middle of a line was not on the disk, so it had no effect.
	whole := raw[:bytes.LastIndexByte(raw, '\n')+1]
	if err := f.Truncate(int64(len(whole))); err != nil {
		return nil, nil, "", fmt.Errorf("control: %w", err)
	}
	j = &journal{f: f, generation: 1}
	n := 0
	for line := range bytes.Lines(whole) {
		n++
		var e entry
		if err := json.Unmarshal(line, &e); err != nil {
			gap = fmt.Sprintf("line %d of the journal cannot be read: %v", n, err)
			continue
		}
		if e.Began != nil {
			j.generation = max(j.generation, e.Began.Generation+1)
		}
		entries = append(entries, e)
	}
	return j, entries, gap, nil
}

// write adds an entry. It returns when that is on the disk, if it must be.
func (j *journal) write(e entry, sure bool) error {
	if j == nil {
		return nil // only runs that look for limits have one
	}
	e.Time = time.Now().UTC()
	raw, err := json.Marshal(e)
	if err != nil {
		return fmt.Errorf("journal: %w", err)
	}
	if j.watch != nil {
		j.watch(e, false)
		defer j.watch(e, true)
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if _, err := j.f.Write(append(raw, '\n')); err != nil {
		return fmt.Errorf("journal: %w", err)
	}
	if !sure {
		return nil
	}
	if err := j.f.Sync(); err != nil {
		return fmt.Errorf("journal: %w", err)
	}
	return nil
}

func (j *journal) close() error {
	if j == nil {
		return nil
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.f.Close()
}

// keep writes an entry before it takes effect. Without a journal nobody could go
// on, so then the run ends.
func (r *run) keep(e entry) error {
	err := r.journal.write(e, true)
	if err != nil {
		r.broken(err.Error())
	}
	return err
}

// jot is keep for what may get lost when the whole machine stops.
func (r *run) jot(e entry) {
	if err := r.journal.write(e, false); err != nil {
		r.broken(err.Error())
	}
}
