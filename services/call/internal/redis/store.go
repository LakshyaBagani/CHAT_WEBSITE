package redis

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/call/internal/call"
)

const (
	timersKey    = "call:timers"
	personPrefix = "p:"
)

func callKey(id call.ID) string      { return "call:" + id.String() }
func groupKey(g call.GroupID) string { return "call:group:" + g.String() }
func millis(t time.Time) string      { return strconv.FormatInt(t.UnixMilli(), 10) }
func optionalMillis(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return millis(t)
}

// save writes one step of a call, if the call is still at the revision that
// the step was planned with. So only one of two servers or devices can win.
//
// KEYS: the call, the timers, the group's running call.
// ARGV: revision ("" for a new call), call id, when all of it ends, when to
// look at it again ("" never), what to do with the group ("claim", "release" or
// ""), and then the fields.
// It returns 1, 0 if the revision is another one, or the id of the call that
// the group already has.
var save = redis.NewScript(`
if (redis.call('HGET', KEYS[1], 'rev') or '') ~= ARGV[1] then return 0 end
if ARGV[5] == 'claim' then
	local other = redis.call('GET', KEYS[3])
	if other and other ~= ARGV[2] then
		local state = redis.call('HGET', 'call:' .. other, 'state')
		if state == 'ringing' or state == 'active' then return other end
	end
	redis.call('SET', KEYS[3], ARGV[2], 'PXAT', ARGV[3])
elseif ARGV[5] == 'release' and redis.call('GET', KEYS[3]) == ARGV[2] then
	redis.call('DEL', KEYS[3])
end
redis.call('DEL', KEYS[1])
redis.call('HSET', KEYS[1], unpack(ARGV, 6))
redis.call('PEXPIREAT', KEYS[1], ARGV[3])
if ARGV[4] == '' then
	redis.call('ZREM', KEYS[2], ARGV[2])
else
	redis.call('ZADD', KEYS[2], ARGV[4], ARGV[2])
end
return 1
`)

// Store keeps calls in call:*.
type Store struct{ client *Client }

// NewStore makes the store.
func NewStore(c *Client) *Store { return &Store{c} }

func (s *Store) Create(ctx context.Context, c call.Call) (created bool, running *call.ID, err error) {
	group := ""
	if c.Kind == call.Group {
		group = "claim"
	}
	answer, err := s.save(ctx, "create", "", group, c)
	if err != nil {
		return false, nil, err
	}
	if text, taken := answer.(string); taken {
		id, err := uuid.Parse(text)
		if err != nil {
			return false, nil, fmt.Errorf("redis: running call: %w", err)
		}
		other := call.ID(id)
		return false, &other, nil
	}
	return answer == int64(1), nil, nil
}

func (s *Store) Save(ctx context.Context, c call.Call) (bool, error) {
	group := ""
	if c.Kind == call.Group && c.IsOver() {
		group = "release"
	}
	answer, err := s.save(ctx, "save", strconv.FormatInt(c.Revision, 10), group, c)
	return answer == int64(1), err
}

func (s *Store) save(ctx context.Context, operation, revision, group string, c call.Call) (answer any, err error) {
	args := append([]any{revision, c.ID.String(), millis(c.Expires()), optionalMillis(c.LookAt), group}, fields(c)...)
	err = s.client.do(ctx, operation, tries, tryFor, func(ctx context.Context) (err error) {
		answer, err = save.Run(ctx, s.client.rdb, []string{callKey(c.ID), timersKey, groupKey(c.Group)}, args...).Result()
		return err
	})
	return answer, err
}

func (s *Store) Load(ctx context.Context, id call.ID) (c call.Call, err error) {
	var got map[string]string
	err = s.client.do(ctx, "load", tries, tryFor, func(ctx context.Context) (err error) {
		got, err = s.client.rdb.HGetAll(ctx, callKey(id)).Result()
		return err
	})
	if err != nil {
		return call.Call{}, err
	}
	if len(got) == 0 {
		return call.Call{}, call.ErrNotFound
	}
	return parse(id, got)
}

func (s *Store) Running(ctx context.Context, g call.GroupID) (id *call.ID, err error) {
	var text string
	err = s.client.do(ctx, "running", tries, tryFor, func(ctx context.Context) (err error) {
		text, err = s.client.rdb.Get(ctx, groupKey(g)).Result()
		if errors.Is(err, redis.Nil) {
			return nil
		}
		return err
	})
	if err != nil || text == "" {
		return nil, err
	}
	parsed, err := uuid.Parse(text)
	if err != nil {
		return nil, fmt.Errorf("redis: running call: %w", err)
	}
	found := call.ID(parsed)
	return &found, nil
}

func (s *Store) Due(ctx context.Context, now time.Time, limit int) (ids []call.ID, err error) {
	var texts []string
	err = s.client.do(ctx, "due", tries, tryFor, func(ctx context.Context) (err error) {
		texts, err = s.client.rdb.ZRangeArgs(ctx, redis.ZRangeArgs{
			Key: timersKey, Start: "-inf", Stop: millis(now), ByScore: true, Count: int64(limit),
		}).Result()
		return err
	})
	if err != nil {
		return nil, err
	}
	for _, text := range texts {
		id, err := uuid.Parse(text)
		if err != nil {
			return nil, fmt.Errorf("redis: timers: %w", err)
		}
		ids = append(ids, call.ID(id))
	}
	return ids, nil
}

func (s *Store) DropTimer(ctx context.Context, id call.ID) error {
	return s.client.do(ctx, "drop_timer", tries, tryFor, func(ctx context.Context) error {
		return s.client.rdb.ZRem(ctx, timersKey, id.String()).Err()
	})
}

func flag(b bool) string {
	if b {
		return "1"
	}
	return "0"
}

// fields are the hash of a call at its next revision.
func fields(c call.Call) []any {
	chat, callee, calleeDevice := c.Group.String(), "", ""
	if c.Kind == call.Direct {
		chat, callee = c.Callee.User.String(), c.Callee.User.String()
		if c.Callee.ID != (call.DeviceID{}) {
			calleeDevice = c.Callee.ID.String()
		}
	}
	list := []any{
		"rev", c.Revision + 1,
		"kind", string(c.Kind), "chat_id", chat, "state", string(c.State), "reason", string(c.Reason),
		"caller", c.Caller.User.String(), "caller_device", c.Caller.ID.String(),
		"callee", callee, "callee_device", calleeDevice,
		"video", flag(c.Video), "blocked", flag(c.Blocked), "room_lost", flag(c.RoomLost),
		"started_ms", millis(c.StartedAt), "ring_until_ms", optionalMillis(c.RingUntil), "look_at_ms", optionalMillis(c.LookAt),
	}
	for u, p := range c.People {
		list = append(list, personPrefix+u.String(),
			strings.Join([]string{string(p.State), p.Device.String(), p.Session, optionalMillis(p.Joined)}, "|"))
	}
	return list
}

// reader parses fields and keeps the first error.
type reader struct {
	fields map[string]string
	err    error
}

func (r *reader) fail(name string) {
	if r.err == nil {
		r.err = fmt.Errorf("%w: field %s", call.ErrDamaged, name)
	}
}

func (r *reader) id(name string) uuid.UUID {
	id, err := uuid.Parse(r.fields[name])
	if err != nil {
		r.fail(name)
	}
	return id
}

func (r *reader) number(name string) int64 {
	n, err := strconv.ParseInt(r.fields[name], 10, 64)
	if err != nil {
		r.fail(name)
	}
	return n
}

func (r *reader) time(name string) time.Time {
	if r.fields[name] == "" {
		return time.Time{}
	}
	return time.UnixMilli(r.number(name))
}

func parse(id call.ID, fields map[string]string) (call.Call, error) {
	r := &reader{fields: fields}
	c := call.Call{
		ID: id, Kind: call.Kind(fields["kind"]), State: call.State(fields["state"]), Reason: call.Reason(fields["reason"]),
		Caller: call.Device{User: call.UserID(r.id("caller")), ID: call.DeviceID(r.id("caller_device"))},
		Video:  fields["video"] == "1", Blocked: fields["blocked"] == "1", RoomLost: fields["room_lost"] == "1",
		StartedAt: r.time("started_ms"), RingUntil: r.time("ring_until_ms"), LookAt: r.time("look_at_ms"),
		Revision: r.number("rev"),
	}
	switch c.State {
	case call.Ringing, call.Running, call.Ending, call.Over:
	default:
		r.fail("state")
	}
	switch c.Kind {
	case call.Direct:
		c.Callee.User = call.UserID(r.id("callee"))
		if fields["callee_device"] != "" {
			c.Callee.ID = call.DeviceID(r.id("callee_device"))
		}
	case call.Group:
		c.Group, c.People = call.GroupID(r.id("chat_id")), map[call.UserID]call.Person{}
		for name, value := range fields {
			if text, isPerson := strings.CutPrefix(name, personPrefix); isPerson {
				u, p, err := parsePerson(text, value)
				if err != nil {
					r.fail("person")
				}
				c.People[u] = p
			}
		}
	default:
		r.fail("kind")
	}
	return c, r.err
}

func parsePerson(user, value string) (call.UserID, call.Person, error) {
	u, err := uuid.Parse(user)
	if err != nil {
		return call.UserID{}, call.Person{}, err
	}
	parts := strings.Split(value, "|")
	if len(parts) != 4 {
		return call.UserID{}, call.Person{}, errors.New("want 4 parts")
	}
	device, err := uuid.Parse(parts[1])
	if err != nil {
		return call.UserID{}, call.Person{}, err
	}
	p := call.Person{State: call.PersonState(parts[0]), Device: call.DeviceID(device), Session: parts[2]}
	if parts[3] != "" {
		ms, err := strconv.ParseInt(parts[3], 10, 64)
		if err != nil {
			return call.UserID{}, call.Person{}, err
		}
		p.Joined = time.UnixMilli(ms)
	}
	return call.UserID(u), p, nil
}
