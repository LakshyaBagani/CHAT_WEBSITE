//go:build integration

package cassandra

import (
	"testing"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
	"github.com/google/uuid"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/storetest"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/testkit"
)

func open(t *testing.T) *Store {
	t.Helper()
	addr := testkit.Cassandra(t)
	admin, err := connect([]string{addr}, "", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	err = admin.Query(`CREATE KEYSPACE chat WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 1}`).ExecContext(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for range 2 { // it can be repeated
		if err := Migrate(t.Context(), []string{addr}, "chat"); err != nil {
			t.Fatal(err)
		}
	}
	store, err := Open([]string{addr}, "chat", func(string, string) func(error) { return func(error) {} })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	if err := store.Ping(t.Context()); err != nil {
		t.Fatal(err)
	}
	return store
}

func TestCassandra(t *testing.T) {
	t.Parallel()
	store := open(t)
	t.Run("contract", func(t *testing.T) { storetest.Run(t, store) })
	t.Run("times to live", func(t *testing.T) { testTTL(t, store) })
}

func testTTL(t *testing.T, store *Store) {
	u := userlog.UserID(uuid.New())
	st, err := store.Claim(t.Context(), u, 1)
	if err != nil {
		t.Fatal(err)
	}
	s := userlog.NewState(u, userlog.Limits{MaxTasks: 10}, st, userlog.Loaded{}, time.Now())
	b := s.NewBatch(time.Now())
	short := func(kind userlog.Kind, key string, body *chatv1.IdRow, isNew bool) {
		b.Puts = append(b.Puts, userlog.Row{RowKey: userlog.RowKey{Kind: kind, Sort: key}, Body: body, TTL: 2 * time.Second, OnlyIfNew: isNew})
	}
	short(userlog.KindID, "a", &chatv1.IdRow{Seq: 1}, true)
	b.Static.LogSeq = 7
	if err := store.Write(t.Context(), u, 1, b); err != nil {
		t.Fatal(err)
	}
	s.Apply(b)
	var ttl int
	key := userlog.RowKey{Kind: userlog.KindID, Sort: "a"}
	err = store.session.Query(`SELECT TTL(body) FROM user_log WHERE user_id = ? AND kind = 'id' AND sort_key = 'a'`, gocql.UUID(u)).ScanContext(t.Context(), &ttl)
	if err != nil || ttl < 1 || ttl > 2 {
		t.Errorf("time to live %d, %v", ttl, err)
	}
	testkit.Eventually(t, 10*time.Second, "the row to expire", func() bool {
		row, err := store.Row(t.Context(), u, key)
		return err == nil && row == nil
	})
	if st, err = store.Claim(t.Context(), u, 2); err != nil || st.LogSeq != 7 || st.Rev != 1 {
		t.Errorf("the static columns did not survive the rows: %+v, %v", st, err)
	}
	b = s.NewBatch(time.Now())
	short(userlog.KindID, "a", &chatv1.IdRow{Seq: 2}, true)
	if err := store.Write(t.Context(), u, 2, b); err != nil {
		t.Errorf("an expired id cannot be used again: %v", err)
	}
}
