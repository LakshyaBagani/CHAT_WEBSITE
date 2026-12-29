package report

import (
	"bytes"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/audit"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/control"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fleet"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/gate"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/phone"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/stats"
)

// Names of the files with one line or object for each stage.
const (
	StagesCSV  = "stages.csv"
	StagesJSON = "stages.json"
)

// stage is all that is known about one stage. What is not known is nil.
type stage struct {
	result  control.StageResult
	row     Row
	placed  *control.Placed // what the workers were told
	servers *Servers
	windows []stats.Window
	step    step
	copies  float64 // that one message should have, for people who are there
}

// column is one value of a stage. It returns nil if nothing was measured, so that
// a missing number never looks like zero.
type column struct {
	name  string
	value func(s stage) any
}

// planned and measured values stand side by side. The two of users, writers and
// calls are those at the end of the stage, all others are averages.
var columns = []column{
	{"index", func(s stage) any { return s.result.Index }},
	{"stage", func(s stage) any { return s.result.Name }},
	{"phase", func(s stage) any { return text(string(s.result.Phase)) }},
	{"row", func(s stage) any {
		if s.result.Row == 0 {
			return nil // the search has added it
		}
		return s.result.Row
	}},
	{"step", func(s stage) any { return text(string(s.step)) }}, // on the way to a limit
	{"verdict", func(s stage) any { return s.result.Verdict }},
	{"why", func(s stage) any { return text(s.result.Why) }},
	{"from_s", func(s stage) any { return number(s.result.From) }},
	{"to_s", func(s stage) any { return number(s.result.To) }},
	{"planned_ramp_s", told(func(p plan.Stage) any { return p.Ramp.Seconds() })},
	{"planned_hold_s", told(func(p plan.Stage) any { return p.Hold.Seconds() })},
	{"measured_s", func(s stage) any { return float64(len(s.windows)) * stats.Width.Seconds() }},

	{"planned_users", func(s stage) any { return s.result.Level.Users }},
	{"users", measured(func(s stage) any { return s.row.Users })},
	{"planned_users_who_write_or_read", func(s stage) any { return s.result.Level.Crowd() }},
	{"planned_writers", func(s stage) any { return s.result.Level.Senders }},
	{"writers", measured(func(s stage) any { return s.row.Writers })},
	{"planned_calls", func(s stage) any { return s.result.Level.PairCalls }},
	{"calls", measured(func(s stage) any { return number(atEnd(s.windows, twoPeople...)) })},
	{"calls_of_first_two", measured(func(s stage) any { return number(atEnd(s.windows, fleet.PairAudio, fleet.PairVideo)) })},
	{"planned_group_calls", func(s stage) any { return s.result.Level.GroupRooms }},
	{"people_in_group_calls", measured(func(s stage) any { return number(atEnd(s.windows, fleet.GroupAudio, fleet.GroupVideo)) })},

	{"planned_messages_per_s_at_end", func(s stage) any { return number(s.result.Level.Sends) }},
	{"planned_messages_per_s", func(s stage) any { return number(s.mean()) }},
	{"offered_per_s", measured(func(s stage) any { return number(s.row.Planned) })},
	{"sent_per_s", measured(func(s stage) any { return number(s.row.Sends) })},
	{"confirmed_per_s", measured(func(s stage) any { return number(s.row.Confirmed) })},
	{"planned_copies_per_s", func(s stage) any { return number(s.mean() * s.copies) }},
	{"delivered_copies_per_s", measured(func(s stage) any { return number(s.row.Copies) })},

	{"tick_p50_ms", took(func(r Row) stats.Number { return r.Tick50 })},
	{"tick_p95_ms", took(func(r Row) stats.Number { return r.Tick95 })},
	{"tick_p99_ms", took(func(r Row) stats.Number { return r.Tick99 })},
	{"two_ticks_p50_ms", took(func(r Row) stats.Number { return r.TwoTicks50 })},
	{"two_ticks_p95_ms", took(func(r Row) stats.Number { return r.TwoTicks95 })},
	{"two_ticks_p99_ms", took(func(r Row) stats.Number { return r.TwoTicks99 })},
	{"direct_p50_ms", took(func(r Row) stats.Number { return r.Direct50 })},
	{"direct_p95_ms", took(func(r Row) stats.Number { return r.Direct95 })},
	{"direct_p99_ms", took(func(r Row) stats.Number { return r.Direct })},
	{"group_p50_ms", took(func(r Row) stats.Number { return r.Group50 })},
	{"group_p95_ms", took(func(r Row) stats.Number { return r.Group95 })},
	{"group_p99_ms", took(func(r Row) stats.Number { return r.Group })},

	{"offered", counted(phone.Due)},
	{"first_tries", counted(phone.Sent)},
	{"confirmed_on_first_try", counted(phone.FirstTry)},
	{"repeats", counted(phone.Retried)},
	{"refused", counted(phone.Refused)},
	{"lost_connections", counted(phone.Lost)},
	{"dropped_calls", measured(func(s stage) any { return s.row.Dropped })},

	{"heavy_writes_per_message", served(func(x *Servers) stats.Number { return x.Heavy })},
	{"plain_writes_per_message", served(func(x *Servers) stats.Number { return x.Plain })},
	{"reads_per_message", served(func(x *Servers) stats.Number { return x.Reads })},
	{"waiting_tasks_highest", served(func(x *Servers) stats.Number { return x.Tasks })},
	{"oldest_waiting_work_s", served(func(x *Servers) stats.Number { return x.Oldest })},

	{"audit_missing_copies", compared(func(a *audit.Stage) int64 { return a.Missing })},
	{"audit_visible_duplicates", compared(func(a *audit.Stage) int64 { return a.Duplicates })},
	{"audit_wrong_order", compared(func(a *audit.Stage) int64 { return a.OutOfOrder })},
}

func text(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func number(f float64) any {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return nil
	}
	return math.Round(f*1000) / 1000
}

// measured is nil for a stage of which no numbers were found.
func measured(value func(s stage) any) func(s stage) any {
	return func(s stage) any {
		if len(s.windows) == 0 {
			return nil
		}
		return value(s)
	}
}

func counted(name string) func(s stage) any {
	return measured(func(s stage) any { return gate.Sum(s.windows, name) })
}

func took(value func(r Row) stats.Number) func(s stage) any {
	return measured(func(s stage) any { return number(float64(value(s.row))) })
}

func told(value func(p plan.Stage) any) func(s stage) any {
	return func(s stage) any {
		if s.placed == nil {
			return nil
		}
		return value(s.placed.Stage)
	}
}

func served(value func(x *Servers) stats.Number) func(s stage) any {
	return func(s stage) any {
		if s.servers == nil {
			return nil
		}
		return number(float64(value(s.servers)))
	}
}

func compared(value func(a *audit.Stage) int64) func(s stage) any {
	return func(s stage) any {
		if s.row.Audit == nil {
			return nil
		}
		return value(s.row.Audit)
	}
}

// mean is how many messages a second were planned on average, for the time that
// the stage really took.
func (s stage) mean() float64 {
	seconds := s.result.To - s.result.From
	if s.placed == nil || seconds <= 0 {
		return math.NaN()
	}
	return s.placed.Stage.Sent(s.placed.Before, time.Duration(seconds*float64(time.Second))) / seconds
}

var twoPeople = []fleet.Cohort{fleet.DirectAudio, fleet.DirectVideo, fleet.RelayAudio, fleet.RelayVideo}

// atEnd is how many people or calls of these kinds there were in the last ten
// seconds.
func atEnd(windows []stats.Window, kinds ...fleet.Cohort) (n float64) {
	last := windows[len(windows)-1:]
	for _, k := range kinds {
		n += float64(gate.Sum(last, "call_active_ms_"+string(k)))
	}
	return n / float64(stats.Width.Milliseconds())
}

// copiesOf is how many people who are there get a message, for a crowd of this
// size. It asks the same function that the workers ask.
func copiesOf(shape fleet.Shape, l plan.Level) float64 {
	const messages = 20_000
	if shape.Users == 0 {
		return math.NaN()
	}
	if l.Crowd() <= 2 {
		return 1 // the first two write to each other
	}
	copies, n := 0, 0
	for ; n < messages; n++ {
		m, ok := shape.Next(uint64(n), l.Crowd(), l.Senders, l.Sends, fleet.NoSkew)
		if !ok {
			return math.NaN()
		}
		for _, u := range shape.Recipients(m) {
			if !shape.Offline(u) {
				copies++
			}
		}
	}
	return float64(copies) / float64(n)
}

// stages puts together what is known about each stage.
func (r *Report) stages() []stage {
	copies := map[[2]int]float64{}
	names := map[int]step{}
	for _, p := range parts {
		maps.Copy(names, r.steps(p.phase))
	}
	all := make([]stage, 0, len(r.Rows))
	for i, x := range r.Rows {
		s := stage{result: r.Result.Stages[i], row: x, windows: within(r.windows, x.From, x.To), step: names[r.Result.Stages[i].Index]}
		if p, ok := r.placed[s.result.Index]; ok {
			s.placed = &p
		}
		for j := range r.Servers {
			if r.Servers[j].row == i {
				s.servers = &r.Servers[j]
			}
		}
		l := s.result.Level
		key := [2]int{l.Crowd(), l.Senders}
		if _, ok := copies[key]; !ok {
			copies[key] = copiesOf(r.Manifest.Shape, l)
		}
		s.copies = copies[key]
		all = append(all, s)
	}
	return all
}

// WriteStages writes what was planned and what was measured in each stage into
// the folder of the run, as a table and as JSON.
func (r *Report) WriteStages(run string) error {
	names := make([]string, len(columns))
	for i, c := range columns {
		names[i] = c.name
	}
	var table, list bytes.Buffer
	w := csv.NewWriter(&table)
	_ = w.Write(names) // a buffer takes everything
	list.WriteString("[")
	for i, s := range r.stages() {
		cells := make([]string, len(columns))
		if i > 0 {
			list.WriteString(",")
		}
		list.WriteString("\n  {")
		for j, c := range columns {
			v := c.value(s)
			raw, err := json.Marshal(v)
			if err != nil {
				return fmt.Errorf("report: %s of %s: %w", c.name, s.result.Name, err)
			}
			if j > 0 {
				list.WriteString(", ")
			}
			fmt.Fprintf(&list, "%q: %s", c.name, raw)
			switch v := v.(type) {
			case nil:
			case float64:
				cells[j] = strconv.FormatFloat(v, 'f', -1, 64)
			default:
				cells[j] = fmt.Sprint(v)
			}
		}
		list.WriteString("}")
		_ = w.Write(cells)
	}
	list.WriteString("\n]\n")
	w.Flush()
	for name, raw := range map[string][]byte{StagesCSV: table.Bytes(), StagesJSON: list.Bytes()} {
		if err := os.WriteFile(filepath.Join(run, name), raw, 0o600); err != nil {
			return fmt.Errorf("report: %w", err)
		}
	}
	return nil
}
