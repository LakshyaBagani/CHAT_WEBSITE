package redis

import (
	"maps"
	"testing"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/access"
)

// Fields that begin with "_" are never members, whoever wrote them.
func TestMemberList(t *testing.T) {
	t.Parallel()
	g := groupAcl(map[string]string{"_v": "7", "_send": "admins", "_new": "x",
		"a": "a", "_j:a": "100", "b": "m", "_j:b": "200", "c": "m", "d": "m", "_j:d": "rubbish"})
	roles := map[string]access.Role{"a": access.Admin, "b": access.Member, "c": access.Member, "d": access.Member}
	if !g.Known || g.Version != 7 || !g.AdminsOnly || !maps.Equal(g.Roles, roles) {
		t.Errorf("list %+v", g)
	}
	if want := map[string]int64{"a": 100, "b": 200}; !maps.Equal(g.JoinedMs, want) {
		t.Errorf("joined %v, want %v", g.JoinedMs, want)
	}
}
