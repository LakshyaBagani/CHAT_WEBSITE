package redisstore

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/proto"

	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/user"
)

const profileTTL = time.Hour

func profileKey(id user.ID) string { return "profile:" + id.String() }

func encodeProfile(p user.Profile) ([]byte, error) {
	m := &userv1.Profile{UserId: p.ID.String(), DisplayName: p.DisplayName, About: p.About}
	if p.Avatar != nil {
		m.AvatarFileId = p.Avatar.String()
	}
	return proto.Marshal(m)
}

// Profiles reads cached profiles. known has an entry for each user that the
// cache knows; it is nil for a deleted one.
func (s *Store) Profiles(ctx context.Context, ids []user.ID) (known map[user.ID]*user.Profile, err error) {
	known = make(map[user.ID]*user.Profile, len(ids))
	if len(ids) == 0 {
		return known, nil
	}
	keys := make([]string, len(ids))
	for i, id := range ids {
		keys[i] = profileKey(id)
	}
	err = s.call(ctx, "profile_get", func(ctx context.Context) error {
		values, err := s.client.MGet(ctx, keys...).Result()
		if err != nil {
			return err
		}
		for i, value := range values {
			body, found := value.(string)
			if !found {
				continue
			}
			if body == "" {
				known[ids[i]] = nil
				continue
			}
			var m userv1.Profile
			if proto.Unmarshal([]byte(body), &m) != nil {
				continue // read it from PostgreSQL
			}
			p := &user.Profile{ID: ids[i], DisplayName: m.DisplayName, About: m.About}
			if avatar, err := user.ParseID[user.FileID](m.AvatarFileId); err == nil {
				p.Avatar = &avatar
			}
			known[ids[i]] = p
		}
		return nil
	})
	return known, err
}

// CacheProfiles stores profiles that were just read from PostgreSQL. It does
// not replace an entry, which can only be newer.
func (s *Store) CacheProfiles(ctx context.Context, list []user.Profile) error {
	return s.call(ctx, "profile_cache", func(ctx context.Context) error {
		_, err := s.client.Pipelined(ctx, func(p redis.Pipeliner) error {
			for _, profile := range list {
				body, err := encodeProfile(profile)
				if err != nil {
					return err
				}
				p.SetNX(ctx, profileKey(profile.ID), body, profileTTL)
			}
			return nil
		})
		return err
	})
}

// PutProfile replaces a cached profile after a change.
func (s *Store) PutProfile(ctx context.Context, p user.Profile) error {
	return s.call(ctx, "profile_put", func(ctx context.Context) error {
		body, err := encodeProfile(p)
		if err != nil {
			return err
		}
		return s.client.Set(ctx, profileKey(p.ID), body, profileTTL).Err()
	})
}

// HideProfile leaves an empty entry for a deleted user. A plain delete would let
// a reader that is still running put the old profile back.
func (s *Store) HideProfile(ctx context.Context, id user.ID) error {
	return s.call(ctx, "profile_put", func(ctx context.Context) error {
		return s.client.Set(ctx, profileKey(id), "", profileTTL).Err()
	})
}
