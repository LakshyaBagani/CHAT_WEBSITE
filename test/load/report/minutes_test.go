package report

import (
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/control"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/gate"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/stats"
)

// Each minute of each stage is in the report with its plan, what was confirmed, who was
// connected, its p99 and its result. The numbers come from the file of a run, where a time
// that is missing or endless is null.
func TestTheReportListsEveryMinute(t *testing.T) {
	good := gate.Minute{Planned: 19_200, Confirmed: 19_204, Due: 19_200, InTime: 19_180, Users: 4_968, Present: 4_999, Server: stats.Number(math.NaN()), P99: 95}
	slow, unknown, never, held := good, good, good, good
	slow.P99, slow.Missed = 278, "single tick since the plan p99 is 278 ms, want at most 250 ms"
	unknown.Unknown, unknown.Missed = 2, "not known: there are no numbers of 20 seconds"
	never.P99, never.Missed = stats.Number(math.Inf(1)), "nothing | came"
	held.Server, held.Users = 200_310, 200_305
	raw, err := json.Marshal(control.Result{Stages: []control.StageResult{
		{Name: "pair"}, {Name: "rate_320", Minutes: []gate.Minute{good, slow, unknown, never}}, {Name: "throughput_10100_confirm", Minutes: []gate.Minute{held, held}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	r := &Report{}
	if err := json.Unmarshal(raw, &r.Result); err != nil {
		t.Fatal(err)
	}
	write := func() string {
		var b strings.Builder
		r.eachMinute(func(format string, args ...any) { fmt.Fprintf(&b, format+"\n", args...) })
		return b.String()
	}
	text := write()
	for _, want := range []string{
		"6 full minutes of steady load: 3 were good, 2 missed a goal, and 1 are not known.",
		"| rate_320 | 1 | 19200 | 19204 | 4968 | 4999 | – | 95 | good |\n",
		"| rate_320 | 2 | 19200 | 19204 | 4968 | 4999 | – | 278 | **missed**: single tick since the plan p99 is 278 ms, want at most 250 ms |\n",
		"| rate_320 | 3 | 19200 | – | – | – | – | – | **not known** (20 of 60 s without numbers) |\n",
		`| over 2000 | **missed**: nothing \| came |` + "\n",
		"| throughput_10100_confirm | 2 | 19200 | 19204 | 200305 | 4999 | 200310 | 95 | good |\n",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("there is no %q in\n%s", want, text)
		}
	}
	// The hold of the goal has its own table, so it is not here twice.
	r.Goal = &Goal{Goal: control.Goal{Stage: "throughput_10100_confirm"}}
	if text := write(); !strings.Contains(text, "| throughput_10100_confirm | 1 to 2 | | | | | | | in the table about the goal |\n") || strings.Contains(text, "200310") {
		t.Error(text)
	}
	r.Result.Stages = r.Result.Stages[:1]
	if text := write(); text != "" {
		t.Errorf("no minute, but %q", text)
	}
}
