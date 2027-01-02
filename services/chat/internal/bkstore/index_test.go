package bkstore

import (
	"log/slog"
	"testing"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/metricstest"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

// Rows that come and go while they are in the table never reach the disk, so its size
// decides how much is written.
func TestTheTableKeepsTheNewestRows(t *testing.T) {
	t.Parallel()
	written := func(table int64) float64 {
		x, err := OpenIndex(t.TempDir(), IndexSizes{Cache: 1 << 20, Table: table}, slog.New(slog.DiscardHandler))
		if err != nil {
			t.Fatal(err)
		}
		defer x.Close() //nolint:errcheck // the folder goes anyway
		rows, body := x.table(), make([]byte, 1000)
		for range 8000 {
			b := rows.batch()
			if err := b.put(userlog.UserID(uuid.New()), kindPlainID, uuid.NewString(), &row{body: body, expires: 1}); err != nil {
				t.Fatal(err)
			}
			if err := b.commit(); err != nil {
				t.Fatal(err)
			}
		}
		reg := prometheus.NewRegistry()
		x.Watch(reg)
		return metricstest.Read(t, reg)["chat_bk_index_written_bytes"]
	}
	// All rows together have 8 MB, and at most 4 tables wait for the disk.
	if small, large := written(1<<20), written(32<<20); small == 0 || large != 0 {
		t.Errorf("%.0f bytes written with tables of 1 MB, %.0f with one of 32 MB", small, large)
	}
}
