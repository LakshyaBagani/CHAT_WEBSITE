package plan

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"
)

// P0 is for measuring what a message costs: a crowd and rates that stay as they are for
// minutes, from a file. Nothing is looked for, so it has no phases. Its people behave as on
// a day, as in the plans for the goal.
const P0 = "p0"

// step is one stage in the file of P0. Times are in seconds.
type step struct {
	Name    string  `json:"name"`
	Users   int     `json:"users"`
	Senders int     `json:"senders"`
	Sends   float64 `json:"sends"`
	Calls   int     `json:"calls"`
	Ramp    int     `json:"ramp"`
	Hold    int     `json:"hold"`
	End     bool    `json:"end"` // it is played also after a missed goal
}

// steps reads the stages of P0.
func steps(path string) (Timeline, error) {
	if path == "" {
		return nil, fmt.Errorf("the profile %s needs a file with its stages", P0)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("the stages of %s: %w", P0, err)
	}
	var list []step
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields() // a name that is written wrongly must not become a zero
	if err := d.Decode(&list); err != nil {
		return nil, fmt.Errorf("the stages of %s in %s: %w", P0, path, err)
	}
	if len(list) == 0 {
		return nil, errors.New("there are no stages in " + path)
	}
	var t Timeline
	for _, s := range list {
		t = append(t, Stage{
			Name: s.Name, Ramp: time.Duration(s.Ramp) * time.Second, Hold: time.Duration(s.Hold) * time.Second, Descent: s.End, Purpose: P0,
			Level: Level{Users: s.Users, Senders: s.Senders, Sends: s.Sends, PairCalls: s.Calls},
		})
	}
	return t, nil
}

// Daily reports whether the people of a plan behave as on a day: some write much, most
// little, and who is away comes back in turns.
func (t Timeline) Daily() bool {
	for _, s := range t {
		if s.Phase != NoPhase || s.Purpose == P0 {
			return true
		}
	}
	return false
}
