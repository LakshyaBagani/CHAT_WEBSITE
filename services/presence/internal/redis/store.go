package redis

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/presence/internal/presence"
)

// lateFor is longer than a refresh can be on its way. For this time a refresh
// cannot undo a close or an unwatch that overtook it.
const lateFor = 5 * time.Second

// Store keeps the keys pres:*. Times inside the values are compared with the
// caller's clock; the time to live in Redis only cleans up.
type Store struct {
	client *Client
	ttl    time.Duration
}

// NewStore makes a store whose entries last for ttl without a refresh.
func NewStore(c *Client, ttl time.Duration) *Store { return &Store{client: c, ttl: ttl} }

func openKey(u presence.UserID) string        { return "pres:open:" + u.String() }
func seenKey(u presence.UserID) string        { return "pres:seen:" + u.String() }
func watchingKey(d presence.DeviceID) string  { return "pres:watching:" + d.String() }
func watchKey(c presence.Chat) string         { return watchPrefix + chatName(c) }
func watcherField(d presence.Device) string   { return d.User.String() + ":" + d.ID.String() }
func openKeys(u presence.UserID) []string     { return []string{openKey(u), seenKey(u), userACLKey(u)} }
func watchingKeys(d presence.Device) []string { return []string{watchingKey(d.ID)} }

const watchPrefix = "pres:watch:"

func chatName(c presence.Chat) string {
	if c.Kind == presence.Group {
		return "g:" + c.ID()
	}
	return "d:" + c.ID()
}

// The scripts for open apps get the keys open, seen and acl, and: device,
// connection, now, expiry, time to live, lateFor (all times in ms).
//
// A closed app stays in the hash for a moment with the time of the close as its
// expiry, so that a refresh that left before the close does not open it again.
// Last seen is also written while the app is open. It is then right when a
// Connection server dies without closing, after the hash itself has ended.
const openHelp = `
local now = tonumber(ARGV[3])
local function connOf(v) return string.match(v, '^([^|]*)|') end
local function expiry(v) return tonumber(string.match(v, '|(%d+)$')) or 0 end
local function anyOpen()
  local found = false
  local all = redis.call('HGETALL', KEYS[1])
  for i = 1, #all, 2 do
    local e = expiry(all[i + 1])
    if e > now then found = true
    elseif e + tonumber(ARGV[6]) <= now then redis.call('HDEL', KEYS[1], all[i]) end
  end
  return found
end
local function open()
  redis.call('HSET', KEYS[1], ARGV[1], ARGV[2] .. '|' .. ARGV[4])
  redis.call('PEXPIRE', KEYS[1], ARGV[5])
  redis.call('SET', KEYS[2], ARGV[3])
end
local function deleted() return redis.call('HGET', KEYS[3], '_s') == 'deleted' end
`

var (
	// openApp returns 1 if the user was offline.
	openApp = redis.NewScript(openHelp + `
if deleted() then return 0 end
local before = anyOpen()
open()
return before and 0 or 1
`)

	// closeApp returns 1 if the user is offline now and was not before.
	closeApp = redis.NewScript(openHelp + `
local old = redis.call('HGET', KEYS[1], ARGV[1])
if not old or connOf(old) ~= ARGV[2] or expiry(old) <= now then return 0 end
redis.call('HSET', KEYS[1], ARGV[1], ARGV[2] .. '|' .. ARGV[3])
if anyOpen() then return 0 end
redis.call('SET', KEYS[2], ARGV[3])
return 1
`)

	refreshApp = redis.NewScript(openHelp + `
if deleted() then return 0 end
local old = redis.call('HGET', KEYS[1], ARGV[1])
if old then
  local same, e = connOf(old) == ARGV[2], expiry(old)
  if e > now and not same then return 0 end
  if e <= now and same and now - e < tonumber(ARGV[6]) then return 0 end
end
open()
return 1
`)
)

// The scripts for open chats get the key watching, and: watcher, chat, expiry,
// time to live. Each watcher ends by itself, because the hash of a person whom
// many watch never ends. An empty value of watching means that a chat was just
// closed.
const watchHelp = `
local function watch()
  local key = '` + watchPrefix + `' .. ARGV[2]
  redis.call('HSET', key, ARGV[1], ARGV[3])
  redis.call('HPEXPIRE', key, ARGV[4], 'FIELDS', 1, ARGV[1])
  redis.call('PEXPIRE', key, ARGV[4])
  redis.call('SET', KEYS[1], ARGV[2], 'PX', ARGV[4])
end
local old = redis.call('GET', KEYS[1])
`

var (
	watchChat = redis.NewScript(watchHelp + `
if old and old ~= '' and old ~= ARGV[2] then redis.call('HDEL', '` + watchPrefix + `' .. old, ARGV[1]) end
watch()
return 1
`)

	// refreshChat returns 0 if the device has another chat open, or none.
	refreshChat = redis.NewScript(watchHelp + `
if old and old ~= ARGV[2] then return 0 end
watch()
return 1
`)

	// unwatchChat gets: watcher, lateFor.
	unwatchChat = redis.NewScript(`
local old = redis.call('GET', KEYS[1])
if old and old ~= '' then redis.call('HDEL', '` + watchPrefix + `' .. old, ARGV[1]) end
redis.call('SET', KEYS[1], '', 'PX', ARGV[2])
return 1
`)
)

func (s *Store) openArgs(d presence.DeviceID, c presence.ConnID, now time.Time) []any {
	return []any{d.String(), c.String(), now.UnixMilli(), now.Add(s.ttl).UnixMilli(), s.ttl.Milliseconds(), lateFor.Milliseconds()}
}

func (s *Store) watchArgs(d presence.Device, c presence.Chat, now time.Time) []any {
	return []any{watcherField(d), chatName(c), now.Add(s.ttl).UnixMilli(), s.ttl.Milliseconds()}
}

func (s *Store) run(ctx context.Context, operation string, script *redis.Script, keys []string, args ...any) (yes bool, err error) {
	err = s.client.do(ctx, operation, tries, tryFor, func(ctx context.Context) error {
		n, err := script.Run(ctx, s.client.rdb, keys, args...).Int()
		yes = n == 1
		return err
	})
	return yes, err
}

func (s *Store) Open(ctx context.Context, d presence.Device, c presence.ConnID, now time.Time) (bool, error) {
	return s.run(ctx, "open_app", openApp, openKeys(d.User), s.openArgs(d.ID, c, now)...)
}

func (s *Store) Close(ctx context.Context, d presence.Device, c presence.ConnID, now time.Time) (bool, error) {
	return s.run(ctx, "close_app", closeApp, openKeys(d.User), s.openArgs(d.ID, c, now)...)
}

func (s *Store) Watch(ctx context.Context, d presence.Device, c presence.Chat, now time.Time) error {
	_, err := s.run(ctx, "watch", watchChat, watchingKeys(d), s.watchArgs(d, c, now)...)
	return err
}

func (s *Store) Unwatch(ctx context.Context, d presence.Device) error {
	_, err := s.run(ctx, "unwatch", unwatchChat, watchingKeys(d), watcherField(d), lateFor.Milliseconds())
	return err
}

func (s *Store) Watchers(ctx context.Context, c presence.Chat, now time.Time) ([]presence.Device, error) {
	var fields map[string]string
	err := s.client.do(ctx, "watchers", tries, tryBatchFor, func(ctx context.Context) (err error) {
		fields, err = s.client.rdb.HGetAll(ctx, watchKey(c)).Result()
		return err
	})
	if err != nil {
		return nil, err
	}
	devices := make([]presence.Device, 0, len(fields))
	for field, expires := range fields {
		if d, ok := parseWatcher(field); ok && isAfter(expires, now) {
			devices = append(devices, d)
		}
	}
	return devices, nil
}

func (s *Store) Refresh(ctx context.Context, ds []presence.DeviceState, now time.Time) ([]bool, error) {
	watching := make([]bool, len(ds))
	err := s.client.do(ctx, "refresh", tries, tryBatchFor, func(ctx context.Context) error {
		chats := make([]*redis.Cmd, len(ds))
		run := func() error {
			_, err := s.client.rdb.Pipelined(ctx, func(p redis.Pipeliner) error {
				for i, d := range ds {
					if d.Open {
						refreshApp.EvalSha(ctx, p, openKeys(d.User), s.openArgs(d.ID, d.Conn, now)...)
					}
					if d.Watching.Kind != presence.NoChat {
						chats[i] = refreshChat.EvalSha(ctx, p, watchingKeys(d.Device), s.watchArgs(d.Device, d.Watching, now)...)
					}
				}
				return nil
			})
			return err
		}
		err := run()
		if redis.HasErrorPrefix(err, "NOSCRIPT") { // the first time, and after a restart of Redis
			for _, script := range []*redis.Script{refreshApp, refreshChat} {
				if err := script.Load(ctx, s.client.rdb).Err(); err != nil {
					return err
				}
			}
			err = run()
		}
		if err != nil {
			return err
		}
		for i, cmd := range chats {
			if cmd == nil {
				continue
			}
			n, err := cmd.Int()
			if err != nil {
				return err
			}
			watching[i] = n == 1
		}
		return nil
	})
	return watching, err
}

func (s *Store) States(ctx context.Context, us []presence.UserID, now time.Time) ([]presence.State, error) {
	states := make([]presence.State, len(us))
	err := s.client.do(ctx, "states", tries, tryBatchFor, func(ctx context.Context) error {
		open := make([]*redis.StringSliceCmd, len(us))
		seen := make([]*redis.StringCmd, len(us))
		_, err := s.client.rdb.Pipelined(ctx, func(p redis.Pipeliner) error {
			for i, u := range us {
				open[i], seen[i] = p.HVals(ctx, openKey(u)), p.Get(ctx, seenKey(u))
			}
			return nil
		})
		if err != nil && !errors.Is(err, redis.Nil) { // Nil: somebody has no last seen
			return err
		}
		for i := range us {
			values, err := open[i].Result()
			if err != nil {
				return err
			}
			ms, err := seen[i].Int64()
			if err != nil && !errors.Is(err, redis.Nil) {
				return err
			}
			states[i] = stateOf(values, ms, now)
		}
		return nil
	})
	return states, err
}

func stateOf(open []string, seenMs int64, now time.Time) presence.State {
	for _, v := range open {
		if _, expires, ok := strings.Cut(v, "|"); ok && isAfter(expires, now) {
			return presence.State{Online: true}
		}
	}
	if seenMs == 0 {
		return presence.State{}
	}
	return presence.State{LastSeen: time.UnixMilli(seenMs)}
}

// Forget leaves the chats that the user's devices had open: they end by
// themselves, and nothing reaches those devices any more.
func (s *Store) Forget(ctx context.Context, u presence.UserID) error {
	return s.client.do(ctx, "forget", tries, tryFor, func(ctx context.Context) error {
		return s.client.rdb.Del(ctx, openKey(u), seenKey(u), watchKey(presence.DirectWith(u))).Err()
	})
}

func parseWatcher(field string) (d presence.Device, ok bool) {
	user, device, ok := strings.Cut(field, ":")
	if !ok {
		return d, false
	}
	u, err := uuid.Parse(user)
	if err != nil {
		return d, false
	}
	id, err := uuid.Parse(device)
	if err != nil {
		return d, false
	}
	return presence.Device{User: presence.UserID(u), ID: presence.DeviceID(id)}, true
}

func isAfter(ms string, now time.Time) bool {
	n, err := strconv.ParseInt(ms, 10, 64)
	return err == nil && n > now.UnixMilli()
}
