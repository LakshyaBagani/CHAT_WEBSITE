package plan

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// The file is the plan of a real run of 2 January 2027.
func TestTheStagesOfP0ComeFromItsFile(t *testing.T) {
	line := must(t, P0, Options{Steps: filepath.Join("testdata", "p0.json")})
	if len(line) != 8 || line.Length() != 1640*time.Second || !line.Daily() || line.Fixed() {
		t.Fatalf("%d stages in %v", len(line), line.Length())
	}
	want := Stage{Name: "rate_320", Ramp: 20 * time.Second, Hold: 13 * time.Minute, Purpose: P0, Level: Level{Users: 5000, Senders: 1280, Sends: 320, PairCalls: 25}}
	if line[5] != want {
		t.Errorf("%+v", line[5])
	}
	for i, s := range line {
		// Nothing is looked for. After a missed goal only the way back is left.
		if s.Phase != NoPhase || s.Check != CheckHold || s.Descent != (i >= 6) {
			t.Errorf("%+v", s)
		}
	}
	if i := line.DescentFrom(3); i != 6 {
		t.Errorf("after a missed goal comes stage %d", i)
	}
}

func TestBadStagesOfP0(t *testing.T) {
	file := func(text string) Options {
		path := filepath.Join(t.TempDir(), "steps.json")
		if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
		return Options{Steps: path}
	}
	const good = `{"name":"a","users":10,"senders":5,"sends":1,"hold":60}`
	if _, err := New(P0, file("["+good+"]")); err != nil {
		t.Error(err)
	}
	for name, c := range map[string]struct {
		options Options
		says    string
	}{
		"no file is named":      {Options{}, "needs a file"},
		"the file is not there": {Options{Steps: filepath.Join(t.TempDir(), "no")}, "no such file"},
		"it is no JSON":         {file("rate 320"), "invalid character"},
		"it is empty":           {file("[]"), "no stages"},
		"a name is wrong":       {file(`[{"name":"a","users":10,"senders":5,"rate":1,"hold":60}]`), "unknown field"},
		"a stage has no length": {file(`[{"name":"a","users":10,"senders":5,"sends":1}]`), "no length"},
		"it has waves":          {Options{Steps: "x", Break: true}, "no optional parts"},
	} {
		if _, err := New(P0, c.options); err == nil || !strings.Contains(err.Error(), c.says) {
			t.Errorf("%s: %v", name, err)
		}
	}
	for _, name := range []string{Small, Core, BK300, Fixed200} {
		if _, err := New(name, Options{Steps: "x"}); err == nil || !strings.Contains(err.Error(), "its own stages") {
			t.Errorf("%s with a file: %v", name, err)
		}
	}
}

// People behave as on a day wherever something is looked for, and in P0.
func TestWhichPlansImitateADay(t *testing.T) {
	for name, want := range map[string]bool{Pair: false, Small: false, Core: false, Break250: false, Axes250: true, Fixed200: true, BK300: true, BKSmall: true} {
		if got := must(t, name, Options{}).Daily(); got != want {
			t.Errorf("%s: %v", name, got)
		}
	}
}
