package redisstore

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/redis/go-redis/v9"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/group/internal/group"
)

const (
	fieldVersion = "_v"
	fieldSend    = "_send"
	asMember     = "m"
	asAdmin      = "a"

	// joinedPrefix and the id of a member make the field with the time in ms when
	// he joined. Readers that do not know it skip fields that begin with "_".
	joinedPrefix = "_j:"
	// joinedVersionPrefix is the same for the version of the group.
	joinedVersionPrefix = "_n:"
)

func aclKey(id group.ID) string { return "acl:group:" + id.String() }

// aclPut replaces a list with a newer version and ignores an older one, so a
// slow reload can never bring back a removed member. It returns 1 if there was no
// list before.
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
redis.call('HSET', KEYS[1], '_v', ARGV[1], '_send', ARGV[2])
for i = 3, #ARGV, 2 do
  redis.call('HSET', KEYS[1], ARGV[i], ARGV[i+1])
end
return have and 0 or 1`)

// PutAcl writes a member list if Redis has an older version. It succeeds only
// when enough standbys have it as well. filled says that there was no list
// before. After a failed try it is true as well: that try may have filled the
// gap without an answer.
func (s *Store) PutAcl(ctx context.Context, acl group.Acl) (filled bool, err error) {
	args := make([]any, 0, 2+2*len(acl.Members)+2*len(acl.JoinedMs)+2*len(acl.JoinedVersion))
	args = append(args, acl.Version, string(acl.SendPolicy))
	for u, role := range acl.Members {
		letter := asMember
		if role == group.RoleAdmin {
			letter = asAdmin
		}
		args = append(args, u.String(), letter)
	}
	for u, ms := range acl.JoinedMs {
		args = append(args, joinedPrefix+u.String(), ms)
	}
	for u, version := range acl.JoinedVersion {
		args = append(args, joinedVersionPrefix+u.String(), version)
	}
	keys := []string{aclKey(acl.Group)}
	tries := 0
	err = s.call(ctx, "acl_put", func(ctx context.Context) error {
		tries++
		if s.waitReplicas == 0 {
			created, err := aclPut.Run(ctx, s.client, keys, args...).Bool()
			filled = created || tries > 1
			return err
		}
		// Both go in one pipeline, because WAIT is about the writes of its
		// connection.
		var put, standbys *redis.Cmd
		_, err := s.client.Pipelined(ctx, func(p redis.Pipeliner) error {
			put = aclPut.Eval(ctx, p, keys, args...)
			standbys = p.Do(ctx, "WAIT", s.waitReplicas, waitLimit.Milliseconds())
			return nil
		})
		if err != nil {
			return err
		}
		created, err := put.Bool()
		if err != nil {
			return err
		}
		filled = created || tries > 1
		have, err := standbys.Int64()
		if err != nil {
			return err
		}
		if have < int64(s.waitReplicas) {
			return fmt.Errorf("only %d of %d standbys have the list", have, s.waitReplicas)
		}
		return nil
	})
	return filled, err
}

// Acls reads the copies of several groups, in the same order. Version 0 means
// that there is none.
func (s *Store) Acls(ctx context.Context, ids []group.ID) ([]group.Acl, error) {
	list := make([]group.Acl, len(ids))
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

// parseAcl keeps what it cannot understand as a member without a role; the
// comparison then sees a difference. The same goes for a time.
func parseAcl(id group.ID, fields map[string]string) group.Acl {
	acl := group.Acl{Group: id, SendPolicy: group.Policy(fields[fieldSend]), Members: make(map[group.UserID]group.Role, len(fields))}
	acl.Version, _ = strconv.ParseInt(fields[fieldVersion], 10, 64)
	for name, letter := range fields {
		if name == fieldVersion || name == fieldSend {
			continue
		}
		if user, ok := strings.CutPrefix(name, joinedPrefix); ok {
			if acl.JoinedMs == nil {
				acl.JoinedMs = map[group.UserID]int64{}
			}
			u, _ := group.ParseID[group.UserID](user)
			acl.JoinedMs[u], _ = strconv.ParseInt(letter, 10, 64)
			continue
		}
		if user, ok := strings.CutPrefix(name, joinedVersionPrefix); ok {
			if acl.JoinedVersion == nil {
				acl.JoinedVersion = map[group.UserID]int64{}
			}
			u, _ := group.ParseID[group.UserID](user)
			acl.JoinedVersion[u], _ = strconv.ParseInt(letter, 10, 64)
			continue
		}
		u, _ := group.ParseID[group.UserID](name)
		switch letter {
		case asMember:
			acl.Members[u] = group.RoleMember
		case asAdmin:
			acl.Members[u] = group.RoleAdmin
		default:
			acl.Members[u] = ""
		}
	}
	return acl
}
