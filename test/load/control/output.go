package control

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/evidence"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fleet"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/gate"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/phone"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/stats"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/worker"
)

// Names of the files of a run.
const (
	ManifestFile  = "manifest.json"
	ResultFile    = "result.json"
	WindowsFile   = "windows.jsonl"   // all numbers of all workers, merged
	RunFile       = "run.jsonl"       // one short line for each ten seconds, for the charts
	StagesFile    = "stages.jsonl"    // when each stage began
	DecisionsFile = "decisions.jsonl" // what was decided, and why
	SummariesFile = "summaries.json"  // what the evidence must hold
	EvidenceDir   = "evidence"
)

// Summaries is what the workers say about their evidence.
type Summaries struct {
	CaughtUp bool               `json:"caught_up"` // everybody who was away has tried; the evidence names those who could not
	Workers  []evidence.Summary `json:"workers"`
}

func read(path string, v any) error {
	raw, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(raw, v); err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	return nil
}

// output writes the files of a run. The first error stays.
type output struct {
	dir string

	mu    sync.Mutex
	files map[string]*os.File
	err   error
}

func newOutput(dir string) (*output, error) {
	if err := os.MkdirAll(filepath.Join(dir, EvidenceDir), 0o700); err != nil {
		return nil, fmt.Errorf("control: %w", err)
	}
	if _, err := os.Stat(filepath.Join(dir, ManifestFile)); err == nil {
		return nil, fmt.Errorf("control: %s has a run already", dir)
	}
	return &output{dir: dir, files: map[string]*os.File{}}, nil
}

// reopen goes on with the files of a controller that has ended.
func reopen(dir string) (*output, error) {
	for _, name := range []string{WindowsFile, RunFile, StagesFile, DecisionsFile, RepairsFile} {
		if err := mend(filepath.Join(dir, name)); err != nil {
			return nil, fmt.Errorf("control: %w", err)
		}
	}
	return &output{dir: dir, files: map[string]*os.File{}}, nil
}

// mend takes away a last line that was cut off.
func mend(path string) error {
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	return os.Truncate(path, int64(bytes.LastIndexByte(raw, '\n')+1))
}

// readLines reads all lines of a file. One that is not there has none.
func readLines[T any](path string) (list []T, err error) {
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	for line := range bytes.Lines(raw) {
		var v T
		if err := json.Unmarshal(line, &v); err != nil {
			return nil, fmt.Errorf("%s: %w", filepath.Base(path), err)
		}
		list = append(list, v)
	}
	return list, nil
}

func (o *output) keep(err error) {
	if err != nil && o.err == nil {
		o.err = fmt.Errorf("control: %w", err)
	}
}

// line adds a line to a file.
func (o *output) line(name string, v any) {
	raw, err := json.Marshal(v)
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.keep(err); err != nil {
		return
	}
	f := o.files[name]
	if f == nil {
		if f, err = os.OpenFile(filepath.Join(o.dir, name), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600); err != nil {
			o.keep(err)
			return
		}
		o.files[name] = f
	}
	_, err = f.Write(append(raw, '\n'))
	o.keep(err)
}

// whole writes a file at once.
func (o *output) whole(name string, v any) {
	err := write(filepath.Join(o.dir, name), v)
	o.mu.Lock()
	defer o.mu.Unlock()
	o.keep(err)
}

// write never leaves half a file behind.
func write(path string, v any) error {
	raw, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	f, err := os.OpenFile(path+".new", os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	_, err = f.Write(append(raw, '\n'))
	if err := errors.Join(err, f.Sync(), f.Close()); err != nil {
		return err
	}
	return os.Rename(path+".new", path)
}

func (o *output) close() error {
	o.mu.Lock()
	defer o.mu.Unlock()
	for _, f := range o.files {
		o.keep(errors.Join(f.Sync(), f.Close()))
	}
	return o.err
}

// Line is one line of RunFile.
type Line struct {
	Elapsed     float64      `json:"elapsed_s"` // the end of the ten seconds
	Stage       string       `json:"stage"`
	Users       int64        `json:"users"`
	WantUsers   int          `json:"planned_users"`
	Senders     int64        `json:"senders"`
	WantSenders int          `json:"planned_senders"`
	SendRPS     float64      `json:"send_rps"`
	WantRPS     float64      `json:"planned_rps"`
	AckRPS      float64      `json:"ack_rps"`
	CopiesRPS   float64      `json:"copies_rps"`
	AudioCalls  float64      `json:"audio_calls"`
	VideoCalls  float64      `json:"video_calls"`
	GroupPeople float64      `json:"group_call_people"`
	WantCalls   int          `json:"planned_calls"`
	WantRooms   int          `json:"planned_rooms"`
	AckP50      stats.Number `json:"ack_p50_ms"`
	AckP95      stats.Number `json:"ack_p95_ms"`
	AckP99      stats.Number `json:"ack_p99_ms"`
	DirectP50   stats.Number `json:"direct_p50_ms"`
	DirectP95   stats.Number `json:"direct_p95_ms"`
	DirectP99   stats.Number `json:"direct_p99_ms"`
	GroupP50    stats.Number `json:"group_p50_ms"`
	GroupP95    stats.Number `json:"group_p95_ms"`
	GroupP99    stats.Number `json:"group_p99_ms"`
	PairP99     stats.Number `json:"pair_p99_ms"` // of the first two users
	FailurePct  float64      `json:"failure_pct"`
	Unsent      int64        `json:"unsent"`
	Lost        int64        `json:"lost_connections"`
}

func line(w stats.Window, stage string, want plan.Level, planned float64) Line {
	perSecond := func(n float64) float64 { return n / stats.Width.Seconds() }
	calls := func(kinds ...fleet.Cohort) (n float64) {
		for _, k := range kinds {
			n += float64(w.Counts["call_active_ms_"+string(k)])
		}
		return n / float64(stats.Width.Milliseconds())
	}
	q := func(name string, q float64) stats.Number { return stats.Number(w.Times[name].Millis(q)) }
	missed, _ := gate.Missed([]stats.Window{w})
	return Line{
		Elapsed: float64(w.Index+1) * stats.Width.Seconds(), Stage: stage,
		Users: w.Gauges["online"], WantUsers: want.Users, Senders: w.Gauges["senders"], WantSenders: want.Senders,
		SendRPS: perSecond(float64(w.Counts[phone.Sent])), WantRPS: perSecond(planned),
		AckRPS: perSecond(float64(w.Counts[phone.Confirmed])), CopiesRPS: perSecond(float64(w.Counts[phone.Copies])),
		AudioCalls:  calls(fleet.DirectAudio, fleet.RelayAudio, fleet.PairAudio),
		VideoCalls:  calls(fleet.DirectVideo, fleet.RelayVideo, fleet.PairVideo),
		GroupPeople: calls(fleet.GroupAudio, fleet.GroupVideo), WantCalls: want.PairCalls, WantRooms: want.GroupRooms,
		AckP50: q(phone.Tick, 0.5), AckP95: q(phone.Tick, 0.95), AckP99: q(phone.Tick, 0.99),
		DirectP50: q(phone.Direct, 0.5), DirectP95: q(phone.Direct, 0.95), DirectP99: q(phone.Direct, 0.99),
		GroupP50: q(phone.InGroup, 0.5), GroupP95: q(phone.InGroup, 0.95), GroupP99: q(phone.InGroup, 0.99),
		PairP99: q(phone.PairShown, 0.99), FailurePct: 100 * missed, Unsent: w.Gauges["unsent"], Lost: w.Counts[phone.Lost],
	}
}

// Decision is one line of DecisionsFile.
type Decision struct {
	Time    time.Time `json:"time"`
	Elapsed float64   `json:"elapsed_s"`
	What    string    `json:"what"`
	Why     string    `json:"why,omitempty"`
}

// Placed is one line of StagesFile: a stage that the workers were told.
type Placed struct {
	worker.Command

	From float64 `json:"from_s"`
}

// placed reads the stages that nobody has judged.
func placed(path string) (stages []StageResult, err error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	for line := range bytes.Lines(raw) {
		var p Placed
		if err := json.Unmarshal(line, &p); err != nil {
			return stages, fmt.Errorf("%s: %w", filepath.Base(path), err)
		}
		for n := len(stages); n > 0 && stages[n-1].From >= p.From; n = len(stages) {
			stages = stages[:n-1] // it was replaced before it began
		}
		if n := len(stages); n > 0 {
			stages[n-1].To = min(stages[n-1].To, p.From)
		}
		stages = append(stages, StageResult{
			Name: p.Stage.Name, Index: p.Index, Phase: p.Stage.Phase, Row: p.Stage.Row, Wave: p.Stage.Wave, Level: p.Stage.Level, From: p.From, To: p.From + p.Stage.Length().Seconds(),
			Verdict: Watched, Why: "the controller was gone before it could judge",
		})
	}
	return stages, nil
}

// StageResult says how the backend did in one stage.
type StageResult struct {
	Name    string       `json:"name"`
	Index   int          `json:"index"`
	Phase   plan.Phase   `json:"phase,omitempty"`
	Row     int          `json:"row,omitempty"` // of the table of the agreed plan; 0: added by the search
	Wave    int          `json:"wave,omitempty"`
	Level   plan.Level   `json:"level"`
	From    float64      `json:"from_s"`
	To      float64      `json:"to_s"`
	Verdict string       `json:"verdict"`
	Why     string       `json:"why,omitempty"`
	Checks  []gate.Check `json:"checks,omitempty"`
	Burst   *gate.Burst  `json:"burst,omitempty"` // only for a burst of a run that looks for limits
	// Minutes are the full ones of a hold with a steady load. Each of them must be good.
	Minutes []gate.Minute `json:"minutes,omitempty"`
}

// Verdicts for stages besides those of gate.Verdict for waves.
const (
	Met     = "met"
	Missed  = "missed"
	Watched = "watched" // there is no goal for this stage
	Useless = "invalid" // the load tool did not do its part
)
