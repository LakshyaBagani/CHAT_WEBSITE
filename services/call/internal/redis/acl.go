package redis

import (
	"context"
	"fmt"
	"strconv"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/call/internal/call"
)

// ACLs reads acl:user:* and acl:group:*, which User and Group write.
type ACLs struct{ client *Client }

// NewACLs makes the reader.
func NewACLs(c *Client) *ACLs { return &ACLs{c} }

func (a *ACLs) Users(ctx context.Context, qs []call.UserQuery) ([]call.UserACL, error) {
	acls := make([]call.UserACL, len(qs))
	err := a.client.do(ctx, "user_acls", tries, tryFor, func(ctx context.Context) error {
		cmds := make([]*redis.SliceCmd, len(qs))
		_, err := a.client.rdb.Pipelined(ctx, func(p redis.Pipeliner) error {
			for i, q := range qs {
				cmds[i] = p.HMGet(ctx, "acl:user:"+q.User.String(), "_v", "_s", q.Other.String())
			}
			return nil
		})
		if err != nil {
			return err
		}
		for i := range qs {
			got := cmds[i].Val()
			if len(got) != 3 {
				return fmt.Errorf("%d fields, want 3", len(got))
			}
			acls[i] = call.UserACL{Known: got[0] != nil, Active: got[1] == "active", Blocked: got[2] != nil}
		}
		return nil
	})
	return acls, err
}

func (a *ACLs) Group(ctx context.Context, g call.GroupID, of ...call.UserID) (acl call.GroupACL, err error) {
	key := "acl:group:" + g.String()
	if len(of) == 0 {
		err = a.client.do(ctx, "group_members", tries, tryBatchFor, func(ctx context.Context) error {
			fields, err := a.client.rdb.HGetAll(ctx, key).Result()
			if err != nil {
				return err
			}
			acl, err = groupACL(fields)
			return err
		})
		return acl, err
	}
	names := []string{"_v"}
	for _, u := range of {
		names = append(names, u.String())
	}
	err = a.client.do(ctx, "group_acl", tries, tryFor, func(ctx context.Context) error {
		got, err := a.client.rdb.HMGet(ctx, key, names...).Result()
		if err != nil {
			return err
		}
		fields := map[string]string{}
		for i, value := range got {
			if text, ok := value.(string); ok {
				fields[names[i]] = text
			}
		}
		acl, err = groupACL(fields)
		return err
	})
	return acl, err
}

func groupACL(fields map[string]string) (call.GroupACL, error) {
	version, known := fields["_v"]
	if !known {
		return call.GroupACL{}, nil
	}
	acl := call.GroupACL{Known: true, Members: make(map[call.UserID]bool, len(fields))}
	var err error
	if acl.Version, err = strconv.ParseInt(version, 10, 64); err != nil {
		return call.GroupACL{}, fmt.Errorf("version of a member list: %w", err)
	}
	for name := range fields {
		if name[:min(1, len(name))] == "_" {
			continue
		}
		id, err := uuid.Parse(name)
		if err != nil {
			return call.GroupACL{}, fmt.Errorf("member list: %w", err)
		}
		acl.Members[call.UserID(id)] = true
	}
	return acl, nil
}
