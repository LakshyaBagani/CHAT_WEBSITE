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
		if got := g.Receivers(tt.sender, tt.at); !slices.Equal(got, tt.want) {
			t.Errorf("message of %s at %d goes to %v, want %v", tt.sender, tt.at, got, tt.want)
		}
	}
}
