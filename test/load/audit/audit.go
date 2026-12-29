// Package audit compares what should have arrived with what the devices have
// seen. It works out the expected copies by itself, from the plan of the fleet
// and the list of written messages, and never trusts a counter of a worker.
package audit

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync"

	"golang.org/x/sync/errgroup"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/evidence"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fleet"
)

// Verdict is the result of an audit.
type Verdict string

// The verdicts. Damaged evidence can never give a PASS.
const (
	Pass    Verdict = "PASS"
	Fail    Verdict = "FAIL"
	Invalid Verdict = "INVALID"
)

// Report is what the audit has found.
type Report struct {
	Verdict Verdict  `json:"verdict"`
	Why     []string `json:"why,omitempty"`

	Files   int   `json:"files"`
	Records int64 `json:"records"`

	// Messages that the plan asked for, and those with a single tick. The actions of
	// a run that imitates a day are not among them, and their copies are not among
	// those that were expected or have arrived. Everything that went wrong counts for
	// actions too.
	Planned   int64 `json:"planned"`
	Confirmed int64 `json:"confirmed"`
	Refused   int64 `json:"refused"` // the server said no, for good
	Unsent    int64 `json:"unsent"`  // no answer until the end
	// SavedSilently were never confirmed, but somebody got them.
	SavedSilently int64 `json:"saved_silently"`

	Expected      int64     `json:"expected_copies"`
	Arrived       int64     `json:"arrived_copies"`
	ArrivedLate   int64     `json:"arrived_after_being_away"`
	Overdue       int64     `json:"arrived_only_after_reconnect"` // although the device was connected before
	Missing       int64     `json:"missing_copies"`               // of confirmed messages
	Unfetched     int64     `json:"unfetched_copies"`             // of confirmed messages, for people who could not connect at the end
	Duplicates    int64     `json:"visible_duplicates"`           // the app would show the message twice
	Resent        int64     `json:"resent_entries"`               // sent again, and recognised by the app
	Wrong         int64     `json:"wrong_recipients"`             // somebody got what was not for them
	Unknown       int64     `json:"unknown_messages"`             // nobody has written them
	OutOfOrder    int64     `json:"order_violations"`             // the app would show a wrong order
	Rearranged    int64     `json:"arrived_out_of_order"`         // but in time to be put in order
	PartlyArrived int64     `json:"unconfirmed_partly_arrived"`
	Ticks         int64     `json:"chats_with_ticks"` // of one sender and one receiver, in one chat
	FalseTicks    int64     `json:"false_ticks"`      // for messages that the other person has not got
	MissingTicks  int64     `json:"missing_ticks"`    // chats in which the sender does not see "delivered" for a message that arrived
	Examples      []Example `json:"examples,omitempty"`

	Stages map[int]*Stage `json:"stages,omitempty"` // by the number of the stage in which a message was written
	// Families are the messages by what they hold, and the actions. Only runs that
	// imitate a day have them.
	Families map[string]*Family `json:"families,omitempty"`
}

// Family is the part of a report about one kind of messages or actions.
type Family struct {
	Planned   int64 `json:"planned"`
	Confirmed int64 `json:"confirmed"`
	Copies    int64 `json:"copies"` // that have arrived
	Missing   int64 `json:"missing_copies"`
	Bytes     int64 `json:"bytes"` // of the texts and files of those that were confirmed
}

func (r *Report) family(name string) *Family {
	if r.Families == nil {
		r.Families = map[string]*Family{}
	}
	f := r.Families[name]
	if f == nil {
		f = &Family{}
		r.Families[name] = f
	}
	return f
}

// Stage is the part of a report about the messages of one stage.
type Stage struct {
	Planned    int64 `json:"planned"`
	Confirmed  int64 `json:"confirmed"`
	Missing    int64 `json:"missing_copies"`
	Duplicates int64 `json:"visible_duplicates"`
	OutOfOrder int64 `json:"order_violations"`
}

func (r *Report) stage(n uint8) *Stage {
	if r.Stages == nil {
		r.Stages = map[int]*Stage{}
	}
	s := r.Stages[int(n)]
	if s == nil {
		s = &Stage{}
		r.Stages[int(n)] = s
	}
	return s
}

// Example is one finding, to look it up in the logs.
type Example struct {
	What  string `json:"what"`
	From  int    `json:"from"`
	Seq   uint32 `json:"seq"`
	User  int    `json:"user,omitempty"`
	Group int    `json:"group,omitempty"`
	At    int64  `json:"at_us,omitempty"`
}

// hold is how long an app waits for the message before, see rule 5 for
// receiving in docs/contracts/websocket.md.
const hold = 10_000_000 // microseconds

const maxExamples = 50

// tickWait is how long before the last connection of a sender ended a message
// must have arrived, so that he must have its double tick.
const tickWait = 60_000_000 // microseconds

// Input is what an audit needs.
type Input struct {
	Dir       string // evidence of all workers
	Scratch   string // for temporary files, on a fast disk
	Run       uint16
	Shape     fleet.Shape
	Summaries []evidence.Summary // what the workers say they have written
	// CaughtUp says that the offline users were connected at the end and have
	// received everything, or that the evidence says who could not. Without it,
	// their copies cannot be judged.
	CaughtUp bool

	absent map[uint32]bool // who could not connect at the end
}

// Run does the audit. The memory it needs depends on the number of parts, not
// on the length of the run.
func Run(in Input) (*Report, error) {
	r := &Report{}
	files, err := evidence.Files(in.Dir)
	if err != nil {
		return nil, err
	}
	r.Files = len(files)
	scratch, err := os.MkdirTemp(in.Scratch, "audit-")
	if err != nil {
		return nil, fmt.Errorf("audit: %w", err)
	}
	defer func() { _ = os.RemoveAll(scratch) }()

	parts, absent, err := split(in, files, scratch, r)
	if err != nil {
		return nil, err
	}
	in.absent = absent
	var g errgroup.Group
	g.SetLimit(max(runtime.GOMAXPROCS(0)/2, 1))
	var mu sync.Mutex
	for i := range parts {
		g.Go(func() error {
			found, err := judge(in, filepath.Join(scratch, partName(i)))
			if err != nil {
				return err
			}
			mu.Lock()
			defer mu.Unlock()
			r.add(found)
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}
	r.decide(in)
	return r, nil
}

func (r *Report) add(o *Report) {
	r.Planned += o.Planned
	r.Confirmed += o.Confirmed
	r.Refused += o.Refused
	r.Unsent += o.Unsent
	r.SavedSilently += o.SavedSilently
	r.Expected += o.Expected
	r.Arrived += o.Arrived
	r.ArrivedLate += o.ArrivedLate
	r.Overdue += o.Overdue
	r.Missing += o.Missing
	r.Unfetched += o.Unfetched
	r.Duplicates += o.Duplicates
	r.Resent += o.Resent
	r.Wrong += o.Wrong
	r.Unknown += o.Unknown
	r.OutOfOrder += o.OutOfOrder
	r.Rearranged += o.Rearranged
	r.PartlyArrived += o.PartlyArrived
	r.Ticks += o.Ticks
	r.FalseTicks += o.FalseTicks
	r.MissingTicks += o.MissingTicks
	for n, from := range o.Stages {
		s := r.stage(uint8(n))
		s.Planned += from.Planned
		s.Confirmed += from.Confirmed
		s.Missing += from.Missing
		s.Duplicates += from.Duplicates
		s.OutOfOrder += from.OutOfOrder
	}
	for name, from := range o.Families {
		s := r.family(name)
		s.Planned += from.Planned
		s.Confirmed += from.Confirmed
		s.Copies += from.Copies
		s.Missing += from.Missing
		s.Bytes += from.Bytes
	}
	r.Examples = append(r.Examples, o.Examples...)
	r.Examples = r.Examples[:min(len(r.Examples), maxExamples)]
}

func (r *Report) invalid(format string, args ...any) {
	r.Verdict = Invalid
	r.Why = append(r.Why, fmt.Sprintf(format, args...))
}

func (r *Report) decide(in Input) {
	if r.Verdict != Invalid {
		r.Verdict = Pass
	}
	fail := func(n int64, what string) {
		if n > 0 {
			r.Why = append(r.Why, fmt.Sprintf("%d %s", n, what))
			if r.Verdict == Pass {
				r.Verdict = Fail
			}
		}
	}
	// Defects of the backend are named also when the evidence has holes.
	fail(r.Missing, "copies of confirmed messages are missing")
	fail(r.Duplicates, "messages would be shown twice")
	fail(r.Wrong, "copies reached the wrong person")
	fail(r.Unknown, "messages arrived that nobody has written")
	fail(r.OutOfOrder, "messages would be shown in the wrong order")
	fail(r.PartlyArrived, "messages without a confirmation reached only some of the people")
	fail(r.FalseTicks, "ticks are for messages that the other person has not got")
	fail(r.MissingTicks, "chats have no tick for messages that arrived")
	fail(r.Unfetched, "copies wait for people who could not connect at the end")
	if r.Unsent > r.SavedSilently {
		r.Why = append(r.Why, fmt.Sprintf("%d messages have no known outcome", r.Unsent-r.SavedSilently))
		if r.Verdict == Pass {
			r.Verdict = Fail
		}
	}
	if !in.CaughtUp {
		r.invalid("the offline users have not caught up, so nothing is known about their copies")
	}
	if r.Planned == 0 {
		r.invalid("there are no messages")
	}
}

const partRecords = 3_000_000

func partName(i int) string { return fmt.Sprintf("part-%04d", i) }

// split sorts the records by sender into parts that fit into memory. Everything
// about one message is then in one part. It also returns who could not connect at
// the end.
func split(in Input, files []string, scratch string, r *Report) (int, map[uint32]bool, error) {
	var expected int64
	written := map[int]evidence.Summary{}
	for _, s := range in.Summaries {
		expected += s.Records
		written[s.Worker] = s
	}
	parts := int(expected/partRecords) + 1
	outs := make([]*partWriter, parts)
	for i := range outs {
		f, err := os.Create(filepath.Join(scratch, partName(i)))
		if err != nil {
			return 0, nil, fmt.Errorf("audit: %w", err)
		}
		outs[i] = &partWriter{file: f, out: bufio.NewWriterSize(f, 1<<18)}
	}

	var g errgroup.Group
	g.SetLimit(runtime.GOMAXPROCS(0))
	var mu sync.Mutex
	seen := map[[2]int]bool{}
	records := map[int]int64{}
	absent := map[uint32]bool{}
	for _, path := range files {
		g.Go(func() error {
			local := make([][]byte, parts)
			var away []uint32
			flush := func(i int) error {
				err := outs[i].write(local[i])
				local[i] = local[i][:0]
				return err
			}
			worker, number, n, err := evidence.ReadFile(path, in.Run, func(rec evidence.Record) error {
				if rec.Kind == evidence.Absent {
					away = append(away, rec.User)
					return nil
				}
				from := rec.User
				if rec.Kind == evidence.Received {
					from = rec.Other
				}
				i := int(from) % parts
				local[i] = encode(local[i], rec)
				if len(local[i]) >= 1<<16 {
					return flush(i)
				}
				return nil
			})
			mu.Lock()
			defer mu.Unlock()
			r.Records += n
			records[worker] += n
			for _, u := range away {
				absent[u] = true
			}
			if errors.Is(err, evidence.ErrDamaged) {
				r.invalid("%v", err)
			} else if err != nil {
				return err
			}
			if key := [2]int{worker, number}; seen[key] {
				r.invalid("the file %s exists twice", evidence.Name(worker, number))
			} else {
				seen[key] = true
			}
			for i := range local {
				if err := flush(i); err != nil {
					return err
				}
			}
			return nil
		})
	}
	err := g.Wait()
	for _, o := range outs {
		err = errors.Join(err, o.close())
	}
	if err != nil {
		return 0, nil, err
	}

	for w := range in.Shape.Workers() {
		s, ok := written[w]
		if !ok {
			r.invalid("worker %d has not finished", w)
			continue
		}
		for n := range s.Files {
			if !seen[[2]int{w, n}] {
				r.invalid("the file %s is missing", evidence.Name(w, n))
			}
		}
		if records[w] != s.Records {
			r.invalid("worker %d wrote %d records, but %d were found", w, s.Records, records[w])
		}
	}
	slices.Sort(r.Why)
	return parts, absent, nil
}

type partWriter struct {
	mu   sync.Mutex
	file *os.File
	out  *bufio.Writer
}

func (p *partWriter) write(b []byte) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, err := p.out.Write(b); err != nil {
		return fmt.Errorf("audit: %w", err)
	}
	return nil
}

func (p *partWriter) close() error { return errors.Join(p.out.Flush(), p.file.Close()) }

// row is what the comparison needs of a record.
type row struct {
	kind, flags, stage           uint8
	user, from, seq, prev, group uint32
	at, extra                    int64

	action bool // of a copy; not in the file
}

const rowSize = 40

func encode(b []byte, r evidence.Record) []byte {
	w := row{kind: uint8(r.Kind), flags: r.Flags, stage: r.Stage, user: r.User, from: r.User, seq: r.Seq, prev: r.Prev, group: r.Group, at: r.At, extra: r.Extra}
	if r.Kind == evidence.Received {
		w.from = r.Other
	} else {
		w.user = r.Other // the recipient of a direct message
	}
	le := binary.LittleEndian
	b = append(b, w.kind, w.flags, w.stage, 0)
	for _, v := range []uint32{w.user, w.from, w.seq, w.prev, w.group} {
		b = le.AppendUint32(b, v)
	}
	return le.AppendUint64(le.AppendUint64(b, uint64(w.at)), uint64(w.extra))
}

func decode(b []byte) row {
	le := binary.LittleEndian
	return row{
		kind: b[0], flags: b[1], stage: b[2], user: le.Uint32(b[4:]), from: le.Uint32(b[8:]), seq: le.Uint32(b[12:]), prev: le.Uint32(b[16:]), group: le.Uint32(b[20:]),
		at: int64(le.Uint64(b[24:])), extra: int64(le.Uint64(b[32:])),
	}
}
