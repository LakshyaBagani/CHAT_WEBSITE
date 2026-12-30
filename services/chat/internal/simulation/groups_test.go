package simulation

import (
	"context"
	"slices"
	"strings"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/storetest"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

// groupMaster is what the actors for the logs of groups see of Cassandra.
type groupMaster struct{ *master }

func (m groupMaster) store() storetest.Groups { return storetest.Groups{Memory: m.w.store} }

func (m groupMaster) LoadPlain(ctx context.Context, group userlog.UserID) (userlog.PlainRows, error) {
	m.w.add("read", 5)
	return through(m.master, group.String(), []string{pointGroupLoad}, func() (userlog.PlainRows, error) { return m.store().LoadPlain(ctx, group) })
}

func (m groupMaster) Entries(ctx context.Context, group userlog.UserID, a, b int64, limit int) ([]*chatv1.LogEntry, error) {
	m.w.add("read", 1)
	return outside(m.master, func() ([]*chatv1.LogEntry, error) { return m.store().Entries(ctx, group, a, b, limit) })
}

func (m groupMaster) WritePlain(ctx context.Context, group userlog.UserID, w userlog.PlainWrite) error {
	name := "facts of a group"
	if len(w.Entries) > 0 {
		name = pointGroupCopy
		m.w.add("ordinary", 1)
		m.w.add("ordinary, "+pointGroupCopy, 1)
	}
	if len(w.IDs)+len(w.Finished) > 0 { // another partition
		m.w.add("ordinary", 1)
		m.w.add("ordinary, facts of a group", 1)
	}
	m.w.numbered(group, w)
	return throughErr(m.master, group.String(), []string{name}, func() error {
		if m.w.scatters() {
			entries := userlog.PlainWrite{Entries: slices.Concat(w.Links, w.Entries), Burnt: w.Burnt}
			rest := w
			rest.Links, rest.Entries, rest.Burnt = nil, nil, nil
			err := m.w.scatter(group, entries)
			_ = m.w.scatter(group, rest)
			return err
		}
		return m.store().WritePlain(ctx, group, w)
	})
}

func (m groupMaster) MessagesAfter(ctx context.Context, group string, after int64, limit int) (rows []userlog.GroupRow, more bool, err error) {
	m.w.add("read", 2)
	m.w.add("read, page of a group", 1)
	rows, err = through(m.master, group, []string{pointGroupRead}, func() (rows []userlog.GroupRow, err error) {
		rows, more, err = m.store().MessagesAfter(ctx, group, after, limit)
		return rows, err
	})
	return rows, more, err
}

func (m groupMaster) MessagesBefore(ctx context.Context, group string, before int64, limit int) ([]userlog.GroupRow, error) {
	m.w.add("read", 2)
	m.w.add("read, start in a group", 1)
	return through(m.master, group, []string{pointGroupStart}, func() ([]userlog.GroupRow, error) { return m.store().MessagesBefore(ctx, group, before, limit) })
}

// HasHint implements actor.HintReader.
func (m *master) HasHint(ctx context.Context, u userlog.UserID) (bool, error) {
	m.w.add("read", 1)
	return outside(m, func() (bool, error) { return m.w.store.HasHint(ctx, u) })
}

// checkProgress is called when nothing is left to do: the numbers of each member must say
// so too.
func (w *world) checkProgress(u userlog.UserID) {
	w.t.Helper()
	numbers := w.store.Plain(u).Groups
	for key, n := range numbers {
		name, group, _ := strings.Cut(key, "/")
		if _, isDevice := userlog.ParseID[userlog.DeviceID](name); isDevice == nil && w.untold(u, group, numbers["told/"+group], n) {
			w.t.Errorf("a device of %s has group %s up to %d, and the ticks are told up to %d", u, short(group), n, numbers["told/"+group])
		}
		if _, started := numbers["start/"+group]; !started {
			w.t.Errorf("%s has %s without a start", u, key)
		}
	}
}

// untold reports whether a group has a message of somebody else in (told, upTo]. Without
// one there is nobody to tell, and the number is saved with the next write.
func (w *world) untold(u userlog.UserID, group string, told, upTo int64) bool {
	if told >= upTo {
		return false
	}
	rows, _, err := storetest.Groups{Memory: w.store}.MessagesAfter(w.t.Context(), group, told, 1<<20)
	if err != nil {
		w.t.Error(err)
	}
	return slices.ContainsFunc(rows, func(r userlog.GroupRow) bool {
		m := r.Entry.GetMessage()
		return m != nil && m.SenderId != u.String() && r.Entry.Seq <= upTo
	})
}

// newGroupLogs makes the actors for the logs of groups of a master.
func (m *master) newGroupLogs(term actor.Mastership) *actor.Registry {
	c := configOf(m.w.setting)
	c.Limits.Group, c.Limits.Shared, c.Limits.KeepHistory = true, false, false
	term.Warm = func(userlog.UserID) *userlog.State { return nil }
	return actor.NewRegistry(c, actor.Deps{Log: m, Plain: groupMaster{m}, Hints: m, Slaves: m, Metrics: m.w.metrics, Logger: discard},
		term, actor.NewBudget(1<<30, m.w.metrics))
}

// groupLogs implements Router.GroupLogs for a server.
func (s *server) groupLogs(group userlog.UserID) (*actor.Registry, bool) {
	id := s.w.shardOf(group)
	s.w.mu.Lock()
	defer s.w.mu.Unlock()
	for _, m := range []*master{s.w.old[id], s.w.masters[id]} {
		if m != nil && m.at == s && !m.dead && !m.over {
			return m.groups, true
		}
	}
	return nil, false
}

// checkGroupLogs compares the log of each group with what its members have sent: every
// message is there once, those of one sender in order.
func (w *world) checkGroupLogs() {
	w.t.Helper()
	w.mu.Lock()
	sent := map[string][]*message{}
	for _, m := range w.sent {
		if w.groups[m.chat] != nil && m.at != nil {
			sent[m.chat] = append(sent[m.chat], m)
		}
	}
	w.mu.Unlock()
	for group, list := range sent {
		id := must(userlog.ParseID[userlog.UserID](group))
		rows := w.store.GroupLog(id)
		real, _ := userlog.Judge(rows)
		has, newest := map[string]int{}, map[string]*chatv1.Message{}
		for _, e := range real {
			m := e.GetMessage()
			if m == nil {
				continue // a link
			}
			has[m.MessageId]++
			if last := newest[m.SenderId]; last != nil && last.SavedAtMs > m.SavedAtMs {
				w.t.Errorf("the log of group %s has a message of %s, and then an older one", short(group), short(m.SenderId))
			}
			newest[m.SenderId] = m
		}
		for _, m := range list {
			if has[m.id] != 1 {
				w.t.Errorf("the log of group %s has message %s %d times", short(group), short(m.id), has[m.id])
				w.set(func() { w.suspect(m.id) })
			}
		}
		w.t.Logf("group %s: %d messages, %d rows, %d of them count", short(group), len(list), len(rows), len(real))
	}
}
