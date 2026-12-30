package group

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"time"

	"github.com/google/uuid"
	"golang.org/x/sync/singleflight"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/group/internal/metrics"
)

const (
	aclTries    = 10              // while Redis keeps losing its data
	loadTries   = 3               // at least 2, see Load
	settleLimit = 5 * time.Second // of all tries together
	unsyncedMax = 500
	comparePage = 20 // groups; a large one is about 50 KB
)

// AclWriter is the copy of the member lists that the other services read.
type AclWriter interface {
	// PutAcl writes a list unless the copy has this version or a newer one. It
	// succeeds only when enough standbys have it as well. filled says that there
	// may have been no copy before.
	PutAcl(ctx context.Context, acl Acl) (filled bool, err error)
	// Acls reads several copies, in the same order. Version 0 means that there
	// is none.
	Acls(ctx context.Context, ids []ID) ([]Acl, error)
}

// AclSync keeps the copy equal to PostgreSQL.
type AclSync struct {
	// JoinTimes: the copy also says when each member joined. All servers of the
	// Group service must know these fields first: an older one takes them for a
	// mistake in the copy. Set it before the first call.
	JoinTimes bool

	store   Store
	cache   AclWriter
	flights singleflight.Group
	metrics *metrics.Metrics
	log     *slog.Logger
}

// NewAclSync makes it.
func NewAclSync(store Store, cache AclWriter, m *metrics.Metrics, log *slog.Logger) *AclSync {
	return &AclSync{store: store, cache: cache, metrics: m, log: log}
}

// Confirm succeeds once the copy has this snapshot or something newer.
func (a *AclSync) Confirm(ctx context.Context, s Snapshot) error {
	_, err := a.settle(ctx, s)
	return err
}

// settle writes s and returns what it wrote last.
//
// A list that is there is only ever replaced by a newer one. But after Redis
// lost its data, a late write of an old list can fill the gap, although a newer
// one was confirmed before. So whoever fills a gap checks the version afterwards
// and writes again. It goes on when the caller leaves, because nobody else would
// notice.
func (a *AclSync) settle(ctx context.Context, s Snapshot) (Snapshot, error) {
	ctx = context.WithoutCancel(ctx)
	written, err := a.write(ctx, s)
	if err != nil {
		// It is unknown what Redis has now. Let the repair job look at it, also
		// if a newer version was confirmed in the meantime.
		return Snapshot{}, errors.Join(err, a.store.MarkUnsynced(ctx, s.ID))
	}
	return written, nil
}

func (a *AclSync) write(ctx context.Context, s Snapshot) (Snapshot, error) {
	ctx, cancel := context.WithTimeout(ctx, settleLimit)
	defer cancel()
	for range aclTries {
		start := time.Now()
		filled, err := a.cache.PutAcl(ctx, a.aclOf(s))
		if err != nil {
			return Snapshot{}, err
		}
		a.metrics.AclWrites.Observe(time.Since(start).Seconds())
		if filled {
			newest, err := a.store.Version(ctx, s.ID)
			if err != nil {
				return Snapshot{}, err
			}
			if newest != s.Version {
				if s, err = a.store.Snapshot(ctx, s.ID); err != nil {
					return Snapshot{}, err
				}
				continue
			}
		}
		return s, a.store.MarkSynced(ctx, s.ID, s.Version)
	}
	return Snapshot{}, errors.New("Redis keeps losing the member list")
}

// aclOf is what the copy must have.
func (a *AclSync) aclOf(s Snapshot) Acl {
	acl := s.Acl()
	if !a.JoinTimes {
		acl.JoinedMs, acl.JoinedVersion = nil, nil
	}
	return acl
}

// same reports whether the copy is right. Join times that nobody asked for do no
// harm; they go with the next change of the group.
func (a *AclSync) same(have, want Acl) bool {
	return have.Version == want.Version && have.SendPolicy == want.SendPolicy && maps.Equal(have.Members, want.Members) &&
		(!a.JoinTimes || maps.Equal(have.JoinedMs, want.JoinedMs) && maps.Equal(have.JoinedVersion, want.JoinedVersion))
}

// Sync writes the newest list.
func (a *AclSync) Sync(ctx context.Context, id ID) (Snapshot, error) {
	s, err := a.store.Snapshot(ctx, id)
	if err != nil {
		return Snapshot{}, err
	}
	return a.settle(ctx, s)
}

// Load answers a miss in Redis: it fills the copy and returns the list. Many
// callers at once cause one load. They share the result and must not change it.
func (a *AclSync) Load(ctx context.Context, id ID) (s Snapshot, err error) {
	// The first load may have started before this call, and have read the group
	// before a removal that is confirmed by now. So each caller compares the
	// version itself. A second load has started later: its result is right, also
	// if the group goes on changing.
	for range loadTries {
		flight := a.flights.DoChan(id.String(), func() (any, error) {
			a.metrics.AclLoads.Inc()
			ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*settleLimit) // others wait for it too
			defer cancel()
			return a.Sync(ctx, id)
		})
		select {
		case <-ctx.Done():
			return Snapshot{}, ctx.Err()
		case r := <-flight:
			if r.Err != nil {
				return Snapshot{}, r.Err
			}
			s = r.Val.(Snapshot)
		}
		newest, err := a.store.Version(ctx, id)
		if err != nil {
			return Snapshot{}, err
		}
		if s.Version >= newest {
			break
		}
	}
	return s, nil
}

// Repair writes the changes that did not reach Redis.
func (a *AclSync) Repair(ctx context.Context) error {
	var waiting []uuid.UUID
	var failed error
	for after := (ID{}); ; {
		ids, err := a.store.Unsynced(ctx, after, unsyncedMax)
		if err != nil {
			return err
		}
		for _, id := range ids {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			// One group must not stop the others. If Redis is down, the breaker
			// makes the rest fail at once.
			if _, err := a.Sync(ctx, id); err != nil {
				waiting = append(waiting, id.UUID)
				failed = err
			}
		}
		if len(ids) < unsyncedMax || failed != nil {
			break
		}
		after = ids[len(ids)-1]
	}
	a.metrics.AclUnsynced.Set(waiting)
	if failed != nil {
		return fmt.Errorf("write member lists: %w", failed)
	}
	return nil
}

// Observe updates the metric on a server whose turn it is not to repair.
func (a *AclSync) Observe(ctx context.Context) error {
	ids, err := a.store.Unsynced(ctx, ID{}, unsyncedMax)
	if err != nil {
		return err
	}
	waiting := make([]uuid.UUID, len(ids))
	for i, id := range ids {
		waiting[i] = id.UUID
	}
	a.metrics.AclUnsynced.Set(waiting)
	return nil
}

// Compare checks the copy of every group and corrects it.
func (a *AclSync) Compare(ctx context.Context) error {
	corrected := 0
	for after := (ID{}); ; {
		page, err := a.store.Page(ctx, after, comparePage)
		if err != nil {
			return err
		}
		if len(page) == 0 {
			break
		}
		ids := make([]ID, len(page))
		for i, s := range page {
			ids[i] = s.ID
		}
		copies, err := a.cache.Acls(ctx, ids)
		if err != nil {
			return err
		}
		for i, s := range page {
			want, have := a.aclOf(s), copies[i]
			if a.same(have, want) {
				continue
			}
			if have.Version >= want.Version {
				// A copy is replaced only by a higher version. If the group itself
				// has changed since it was read, the copy is probably right, and
				// its version stays.
				raised, err := a.store.RaiseVersion(ctx, s.ID, want.Version, have.Version+1)
				if err != nil {
					return err
				}
				if !raised {
					continue
				}
			}
			corrected++
			if _, err := a.Sync(ctx, s.ID); err != nil {
				return err
			}
		}
		after = ids[len(ids)-1]
	}
	if corrected > 0 {
		a.log.InfoContext(ctx, "corrected member lists in Redis", "count", corrected)
	}
	return nil
}
