package redis

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/connection/internal/connection"
)

// limitTTL is longer than the state of a limiter can matter.
const limitTTL = 2 * time.Minute

// Limiter counts the messages of each user with GCRA: rl:msg:{user id} holds
// the time in microseconds at which the user would have used up nothing.
type Limiter struct {
	client *Client
	now    func() time.Time
	every  time.Duration // one message is allowed each
	burst  int
}

// NewLimiter allows perMinute messages a minute, and burst at once.
func NewLimiter(c *Client, now func() time.Time, perMinute, burst int) *Limiter {
	return &Limiter{client: c, now: now, every: time.Minute / time.Duration(perMinute), burst: burst}
}

// ARGV: now, interval, allowed lead (all in microseconds), time to live in ms.
// Returns 0, or the microseconds to wait. A refused message is not counted.
var takeOne = redis.NewScript(`
local now, every, lead = tonumber(ARGV[1]), tonumber(ARGV[2]), tonumber(ARGV[3])
local tat = math.max(tonumber(redis.call('GET', KEYS[1]) or 0), now)
if tat - now > lead then return tat - now - lead end
redis.call('SET', KEYS[1], string.format('%.0f', tat + every), 'PX', ARGV[4])
return 0
`)

// Take counts one message of the user. It is tried once, because a second try
// could count the message twice.
func (l *Limiter) Take(ctx context.Context, u connection.UserID) (wait time.Duration, err error) {
	err = l.client.do(ctx, "take_message", 1, tryFor, func(ctx context.Context) error {
		us, err := takeOne.Run(ctx, l.client.rdb, []string{"rl:msg:" + u.String()},
			l.now().UnixMicro(), l.every.Microseconds(), (time.Duration(l.burst-1) * l.every).Microseconds(),
			limitTTL.Milliseconds()).Int64()
		wait = time.Duration(us) * time.Microsecond
		return err
	})
	return wait, err
}
