package redis

import (
	"context"
	"fmt"

	"github.com/redis/go-redis/v9"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/presence/internal/presence"
)

// ACLs reads acl:user:* and acl:group:*, which User and Group write.
type ACLs struct{ client *Client }

// NewACLs makes the reader.
func NewACLs(c *Client) *ACLs { return &ACLs{c} }

func userACLKey(u presence.UserID) string { return "acl:user:" + u.String() }

func (a *ACLs) Users(ctx context.Context, qs []presence.UserQuery) ([]presence.UserACL, error) {
	acls := make([]presence.UserACL, len(qs))
	err := a.client.do(ctx, "user_acls", tries, tryBatchFor, func(ctx context.Context) error {
		cmds := make([]*redis.SliceCmd, len(qs))
		_, err := a.client.rdb.Pipelined(ctx, func(p redis.Pipeliner) error {
			for i, q := range qs {
				cmds[i] = p.HMGet(ctx, userACLKey(q.User), fields(q.Others, "_v", "_s")...)
			}
			return nil
		})
		if err != nil {
			return err
		}
		for i, q := range qs {
			got := cmds[i].Val()
			if len(got) != len(q.Others)+2 {
				return fmt.Errorf("%d fields, want %d", len(got), len(q.Others)+2)
			}
			acls[i] = presence.UserACL{Known: got[0] != nil, Active: got[1] == "active", Blocked: present(q.Others, got[2:])}
		}
		return nil
	})
	return acls, err
}

func (a *ACLs) Group(ctx context.Context, g presence.GroupID, of []presence.UserID) (acl presence.GroupACL, err error) {
	err = a.client.do(ctx, "group_acl", tries, tryBatchFor, func(ctx context.Context) error {
		got, err := a.client.rdb.HMGet(ctx, "acl:group:"+g.String(), fields(of, "_v")...).Result()
		if err != nil {
			return err
		}
		if len(got) != len(of)+1 {
			return fmt.Errorf("%d fields, want %d", len(got), len(of)+1)
		}
		acl = presence.GroupACL{Known: got[0] != nil, Members: present(of, got[1:])}
		return nil
	})
	return acl, err
}

func fields(us []presence.UserID, first ...string) []string {
	for _, u := range us {
		first = append(first, u.String())
	}
	return first
}

// present returns the users whose field exists.
func present(us []presence.UserID, values []any) map[presence.UserID]bool {
	found := map[presence.UserID]bool{}
	for i, u := range us {
		if values[i] != nil {
			found[u] = true
		}
	}
	return found
}
