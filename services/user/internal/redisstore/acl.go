package redisstore

import (
	"context"
	"fmt"
	"strconv"

	"github.com/redis/go-redis/v9"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/user"
)

func aclKey(id user.ID) string { return "acl:user:" + id.String() }

// aclPut replaces a list with a newer version and ignores an older one, so a
// slow reload can never undo a block.
//
// It also writes when the version is not newer: the version that is there
// already. That changes nothing, but WAIT counts only standbys that have this
// connection's last write. Without one, a repeat after a failed WAIT would be
// confirmed without any standby having the list.
var aclPut = redis.NewScript(`
local have = redis.call('HGET', KEYS[1], '_v')
if have and tonumber(have) >= tonumber(ARGV[1]) then
  redis.call('HSET', KEYS[1], '_v', have)
  return 0
end
redis.call('DEL', KEYS[1])
redis.call('HSET', KEYS[1], '_v', ARGV[1], '_s', ARGV[2])
for i = 3, #ARGV do
  redis.call('HSET', KEYS[1], ARGV[i], '1')
end
return 1`)

// PutAcl writes a user's state and block list if Redis has an older version. It
// succeeds only when enough standbys have it as well.
func (s *Store) PutAcl(ctx context.Context, acl user.Acl) error {
	args := make([]any, 0, 2+len(acl.Blocked))
	args = append(args, acl.Version, string(acl.State))
	for _, id := range acl.Blocked {
		args = append(args, id.String())
	}
	keys := []string{aclKey(acl.User)}
	return s.call(ctx, "acl_put", func(ctx context.Context) error {
		if s.waitReplicas == 0 {
			return aclPut.Run(ctx, s.client, keys, args...).Err()
		}
		// Both go in one pipeline: WAIT is about the writes of its connection, and
		// a retry must repeat the write on the connection that it waits on. The
		// answer can take as long as WAIT itself, and a little more.
		var standbys *redis.Cmd
		_, err := s.client.WithTimeout(2*tryLimit).Pipelined(ctx, func(p redis.Pipeliner) error {
			aclPut.Eval(ctx, p, keys, args...)
			standbys = p.Do(ctx, "WAIT", s.waitReplicas, tryLimit.Milliseconds())
			return nil
		})
		if err != nil {
			return err
		}
		have, err := standbys.Int64()
		if err != nil {
			return err
		}
		if have < int64(s.waitReplicas) {
			return fmt.Errorf("only %d of %d standbys have the list", have, s.waitReplicas)
		}
		return nil
	})
}

// Acls reads the copies of several users, in the same order. Version 0 means
// that there is none.
func (s *Store) Acls(ctx context.Context, ids []user.ID) ([]user.Acl, error) {
	list := make([]user.Acl, len(ids))
	err := s.call(ctx, "acl_get", func(ctx context.Context) error {
		replies := make([]*redis.MapStringStringCmd, len(ids))
		_, err := s.client.Pipelined(ctx, func(p redis.Pipeliner) error {
			for i, id := range ids {
				replies[i] = p.HGetAll(ctx, aclKey(id))
			}
			return nil
		})
		if err != nil {
			return err
		}
		for i, reply := range replies {
			list[i] = parseAcl(ids[i], reply.Val())
		}
		return nil
	})
	return list, err
}

// parseAcl leaves out what it cannot read; the comparison then sees a difference.
func parseAcl(id user.ID, fields map[string]string) user.Acl {
	acl := user.Acl{User: id, State: user.State(fields["_s"])}
	acl.Version, _ = strconv.ParseInt(fields["_v"], 10, 64)
	for name := range fields {
		if blocked, err := user.ParseID[user.ID](name); err == nil {
			acl.Blocked = append(acl.Blocked, blocked)
		}
	}
	return acl
}
