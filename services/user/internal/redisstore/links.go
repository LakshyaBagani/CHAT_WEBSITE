package redisstore

import (
	"context"
	"encoding/hex"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/user"
)

// Link is a website that waits for a phone.
type Link struct {
	ID         user.LinkID
	SecretHash []byte
	Code       string
	Name       string
	Approved   bool
	User       user.ID       // once approved
	Device     user.DeviceID // once approved
}

func linkKey(id user.LinkID) string  { return "link:" + id.String() }
func linkCodeKey(code string) string { return "link:code:" + code }
func linkTriesKey(id user.ID) string { return "link:tries:" + id.String() }
func otpKey(n user.Number) string    { return "dev:otp:" + n.Reveal() }

const (
	linkApproved = "approved"
)

// linkNew stores a session and its code together, unless the code is taken.
var linkNew = redis.NewScript(`
if redis.call('EXISTS', KEYS[2]) == 1 then return 0 end
redis.call('HSET', KEYS[1], 'secret_hash', ARGV[2], 'code', ARGV[3], 'name', ARGV[4], 'state', 'waiting')
redis.call('PEXPIRE', KEYS[1], ARGV[5])
redis.call('SET', KEYS[2], ARGV[1], 'PX', ARGV[5])
return 1`)

// CreateLink stores a waiting session for ttl. created is false if the code is
// in use by another one.
func (s *Store) CreateLink(ctx context.Context, l Link, ttl time.Duration) (created bool, err error) {
	err = s.call(ctx, "link_create", func(ctx context.Context) error {
		created, err = linkNew.Run(ctx, s.client, []string{linkKey(l.ID), linkCodeKey(l.Code)},
			l.ID.String(), hex.EncodeToString(l.SecretHash), l.Code, l.Name, ttl.Milliseconds()).Bool()
		return err
	})
	return created, err
}

// Link reads a session. ErrNotFound once it has expired.
func (s *Store) Link(ctx context.Context, id user.LinkID) (Link, error) {
	l := Link{ID: id}
	err := s.call(ctx, "link_get", func(ctx context.Context) error {
		fields, err := s.client.HGetAll(ctx, linkKey(id)).Result()
		if err != nil {
			return err
		}
		if len(fields) == 0 {
			return ErrNotFound
		}
		if l.SecretHash, err = hex.DecodeString(fields["secret_hash"]); err != nil {
			return fmt.Errorf("link session: secret_hash: %w", err)
		}
		l.Code, l.Name = fields["code"], fields["name"]
		if fields["state"] != linkApproved {
			return nil
		}
		l.Approved = true
		if l.User, err = user.ParseID[user.ID](fields["user_id"]); err != nil {
			return fmt.Errorf("link session: user_id: %w", err)
		}
		if l.Device, err = user.ParseID[user.DeviceID](fields["device_id"]); err != nil {
			return fmt.Errorf("link session: device_id: %w", err)
		}
		return nil
	})
	return l, err
}

// LinkByCode finds the session of a typed code.
func (s *Store) LinkByCode(ctx context.Context, code string) (id user.LinkID, err error) {
	err = s.call(ctx, "link_by_code", func(ctx context.Context) error {
		text, err := s.client.Get(ctx, linkCodeKey(code)).Result()
		if err != nil {
			return err
		}
		id, err = user.ParseID[user.LinkID](text)
		return err
	})
	return id, err
}

// linkApprove keeps the TTL. It must not make an expired session again.
var linkApprove = redis.NewScript(`
local state = redis.call('HGET', KEYS[1], 'state')
if not state then return 0 end
if state == ARGV[1] then
  if redis.call('HGET', KEYS[1], 'device_id') == ARGV[3] then return 1 end
  return 0
end
redis.call('HSET', KEYS[1], 'state', ARGV[1], 'user_id', ARGV[2], 'device_id', ARGV[3])
return 1`)

// ApproveLink gives the session its device. It can be repeated. ErrNotFound if
// the session has expired or has another device.
func (s *Store) ApproveLink(ctx context.Context, id user.LinkID, u user.ID, d user.DeviceID) error {
	return s.call(ctx, "link_approve", func(ctx context.Context) error {
		ok, err := linkApprove.Run(ctx, s.client, []string{linkKey(id)}, linkApproved, u.String(), d.String()).Bool()
		if err == nil && !ok {
			return ErrNotFound
		}
		return err
	})
}

var linkTry = redis.NewScript(`
local n = redis.call('INCR', KEYS[1])
if n == 1 then redis.call('PEXPIRE', KEYS[1], ARGV[1]) end
return {n, redis.call('PTTL', KEYS[1])}`)

// CountLinkTry counts a try before it is checked, so that many at once cannot
// slip through. window starts with the first one; left is the rest of it.
func (s *Store) CountLinkTry(ctx context.Context, u user.ID, window time.Duration) (tries int, left time.Duration, err error) {
	err = s.call(ctx, "link_try", func(ctx context.Context) error {
		reply, err := linkTry.Run(ctx, s.client, []string{linkTriesKey(u)}, window.Milliseconds()).Int64Slice()
		if err != nil {
			return err
		}
		tries, left = int(reply[0]), time.Duration(reply[1])*time.Millisecond
		return nil
	})
	return tries, left, err
}

var linkUntry = redis.NewScript(`
if redis.call('EXISTS', KEYS[1]) == 1 then return redis.call('DECR', KEYS[1]) end
return 0`)

// UncountLinkTry takes back a try that was right.
func (s *Store) UncountLinkTry(ctx context.Context, u user.ID) error {
	return s.call(ctx, "link_try", func(ctx context.Context) error {
		return linkUntry.Run(ctx, s.client, []string{linkTriesKey(u)}).Err()
	})
}

// SaveOTP keeps the last code of a number. Only for development.
func (s *Store) SaveOTP(ctx context.Context, n user.Number, code string, ttl time.Duration) error {
	return s.call(ctx, "otp_save", func(ctx context.Context) error {
		return s.client.Set(ctx, otpKey(n), code, ttl).Err()
	})
}

// OTP reads the last code of a number. Only for development.
func (s *Store) OTP(ctx context.Context, n user.Number) (code string, err error) {
	err = s.call(ctx, "otp_read", func(ctx context.Context) error {
		code, err = s.client.Get(ctx, otpKey(n)).Result()
		return err
	})
	return code, err
}
