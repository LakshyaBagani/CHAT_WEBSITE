// Package account has profiles, blocks, contact matching and the deletion of an
// account.
package account

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/metrics"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/postgres"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/user"
)

const (
	aclTries = 5               // reads of a list that keeps changing
	aclLimit = 5 * time.Second // of all tries together
	aclBatch = 500
)

// AclCache is the copy of block lists that the other services read.
// *redisstore.Store has it; tests make it fail.
type AclCache interface {
	PutAcl(ctx context.Context, acl user.Acl) error
	Acls(ctx context.Context, ids []user.ID) ([]user.Acl, error)
}

// AclSync keeps the copy equal to PostgreSQL.
type AclSync struct {
	db      *postgres.DB
	cache   AclCache
	metrics *metrics.Metrics
	log     *slog.Logger
}

// NewAclSync makes it.
func NewAclSync(db *postgres.DB, cache AclCache, m *metrics.Metrics, log *slog.Logger) *AclSync {
	return &AclSync{db: db, cache: cache, metrics: m, log: log}
}

// Load reads a user's state and block list and writes the copy. When it
// succeeds, the copy has what it returns or something newer.
//
// It goes on when the caller leaves: it may just have written an old list, and
// nobody else would notice.
func (s *AclSync) Load(ctx context.Context, u user.ID) (user.Acl, error) {
	ctx = context.WithoutCancel(ctx)
	acl, err := s.load(ctx, u)
	if err != nil && !errors.Is(err, postgres.ErrNotFound) {
		// It is unknown what Redis has now. Let the repair job look at it, also
		// if a newer version was confirmed in the meantime.
		return user.Acl{}, errors.Join(err, s.db.AclUnsynced(ctx, u))
	}
	return acl, err
}

func (s *AclSync) load(ctx context.Context, u user.ID) (user.Acl, error) {
	ctx, cancel := context.WithTimeout(ctx, aclLimit)
	defer cancel()
	for range aclTries {
		acl, err := s.db.Acl(ctx, u)
		if err != nil {
			return user.Acl{}, err
		}
		if err := s.cache.PutAcl(ctx, acl); err != nil {
			return user.Acl{}, err
		}
		// If Redis lost its data in between, this could have written an old list
		// after a newer one. The newest version tells.
		newest, err := s.db.AclVersion(ctx, u)
		if err != nil {
			return user.Acl{}, err
		}
		if newest == acl.Version {
			return acl, s.db.AclSynced(ctx, u, acl.Version)
		}
	}
	return user.Acl{}, errors.New("the block list keeps changing")
}

// Sync succeeds once the copy has every change that is saved now.
func (s *AclSync) Sync(ctx context.Context, u user.ID) error {
	_, err := s.Load(ctx, u)
	return err
}

// Repair writes the changes that did not reach Redis.
func (s *AclSync) Repair(ctx context.Context) error {
	var waiting []user.ID
	var failed error
	for after := (user.ID{}); ; {
		ids, err := s.db.UnsyncedUsers(ctx, after, aclBatch)
		if err != nil {
			return err
		}
		for _, id := range ids {
			if failed == nil { // Redis fails for all of them alike
				failed = s.Sync(ctx, id)
			}
			if failed != nil {
				waiting = append(waiting, id)
			}
		}
		if len(ids) < aclBatch || failed != nil {
			break
		}
		after = ids[len(ids)-1]
	}
	s.metrics.AclUnsynced.Set(waiting)
	if failed != nil {
		return fmt.Errorf("write block lists: %w", failed)
	}
	return nil
}

// Observe updates the metric on a server whose turn it is not to repair.
func (s *AclSync) Observe(ctx context.Context) error {
	waiting, err := s.db.UnsyncedUsers(ctx, user.ID{}, aclBatch)
	if err != nil {
		return err
	}
	s.metrics.AclUnsynced.Set(waiting)
	return nil
}

// Compare checks the copy of every active user and corrects it.
func (s *AclSync) Compare(ctx context.Context) error {
	corrected := 0
	for after := (user.ID{}); ; {
		lists, err := s.db.ActiveAcls(ctx, after, aclBatch)
		if err != nil {
			return err
		}
		if len(lists) == 0 {
			break
		}
		ids := make([]user.ID, len(lists))
		for i, acl := range lists {
			ids[i] = acl.User
		}
		copies, err := s.cache.Acls(ctx, ids)
		if err != nil {
			return err
		}
		for i, want := range lists {
			if sameAcl(want, copies[i]) {
				continue
			}
			corrected++
			// A copy is replaced only by a higher version. If the list changed
			// just now, a higher number does no harm.
			if have := copies[i].Version; have >= want.Version {
				if err := s.db.RaiseAclVersion(ctx, want.User, have); err != nil {
					return err
				}
			}
			if err := s.Sync(ctx, want.User); err != nil {
				return err
			}
		}
		after = ids[len(ids)-1]
	}
	if corrected > 0 {
		s.log.InfoContext(ctx, "corrected block lists in Redis", "count", corrected)
	}
	return nil
}

func sameAcl(a, b user.Acl) bool {
	return a.Version == b.Version && a.State == b.State && slices.Equal(sorted(a.Blocked), sorted(b.Blocked))
}

func sorted(ids []user.ID) []user.ID {
	return slices.SortedFunc(slices.Values(ids), func(a, b user.ID) int { return slices.Compare(a.UUID[:], b.UUID[:]) })
}
