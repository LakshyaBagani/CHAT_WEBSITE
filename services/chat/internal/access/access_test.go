package access

import (
	"slices"
	"testing"
)

func TestReceivers(t *testing.T) {
	t.Parallel()
	g := GroupAcl{Roles: map[string]Role{"a": Admin, "b": Member, "c": Member, "d": Member},
		JoinedMs: map[string]int64{"a": 1, "b": 100, "c": 10_101, "left": 1}} // the time of d is not known
	for _, tt := range []struct {
		sender string
		at     int64
		want   []string
	}{{"a", 100, []string{"b", "d"}}, {"a", 101, []string{"b", "c", "d"}}, {"left", -9_999, []string{"a", "d"}}} {
		if got := g.Receivers(tt.sender, 0, tt.at); !slices.Equal(got, tt.want) {
			t.Errorf("message of %s at %d goes to %v, want %v", tt.sender, tt.at, got, tt.want)
		}
	}
}

// With versions no clock counts, except for somebody who joined between the look at
// the list and the save: the app of the sender waits for him.
func TestReceiversByVersion(t *testing.T) {
	t.Parallel()
	g := GroupAcl{Roles: map[string]Role{"a": Admin, "early": Member, "late": Member, "old": Member},
		JoinedMs:      map[string]int64{"a": 1, "early": 5_000, "late": 100, "old": 1},
		JoinedVersion: map[string]int64{"a": 1, "early": 3, "late": 4}} // old joined before there were versions
	for _, tt := range []struct {
		name        string
		version, at int64
		want        []string
	}{
		{"the clock of Group is ahead", 3, 50, []string{"early", "old"}},
		{"joined just after the message", 3, 99, []string{"early", "old"}},
		{"joined while it was saved", 3, 100, []string{"early", "late", "old"}},
		{"joined before it", 4, 50, []string{"early", "late", "old"}},
	} {
		if got := g.Receivers("a", tt.version, tt.at); !slices.Equal(got, tt.want) {
			t.Errorf("%s: goes to %v, want %v", tt.name, got, tt.want)
		}
	}
}
