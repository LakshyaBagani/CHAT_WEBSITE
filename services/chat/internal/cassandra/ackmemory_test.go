package cassandra

import (
	"fmt"
	"runtime"
	"testing"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/ackbatch"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/metrics"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

// TestMemoryOfAcks compares the memory that the scheduler reserves for acks with
// what is in use when the acks of many users are being saved at the same moment:
// ticket, map, numbers and the arguments of the statements. The write also has
// what an ack brings with it: finished work and deletes.
func TestMemoryOfAcks(t *testing.T) {
	const users = 500
	store := newStore(&gocql.Session{}, 1, unmeasured, metrics.New(prometheus.NewRegistry()))
	for _, count := range []int{1, 2, 5, 20} {
		t.Run(fmt.Sprint(count, " devices"), func(t *testing.T) {
			acks := ackbatch.New(ackbatch.Config{Acks: 1 << 30, Delay: time.Hour, Bytes: 1 << 40, Writes: 1}, time.Now,
				metrics.NewAcks(prometheus.NewRegistry()))
			type save struct {
				ticket  *ackbatch.Ticket
				waiting userlog.Acks
				write   userlog.PlainWrite
				batch   *gocql.Batch
			}
			saves := make([]save, users)
			before, driver := heap(), 0
			for i := range saves {
				s := save{waiting: userlog.Acks{}, write: userlog.PlainWrite{
					Confirmed: map[string]int64{},
					Finished: map[userlog.Work]int64{userlog.WorkDelivered: 1, userlog.WorkIDs: 1, userlog.WorkPush: 1,
						userlog.WorkCopy: 1, userlog.WorkReceipts: 1},
					DeleteEntriesTo: 1, DeleteMessagesTo: 1, DeleteTasksTo: "0000000000000001:00", DeleteLogTasksTo: "0000000000000001:00",
				}}
				for range count {
					device := userlog.DeviceID(uuid.New())
					ticket, err := acks.Add(s.ticket, true)
					if err != nil {
						t.Fatal(err)
					}
					s.ticket, s.waiting[device], s.write.Confirmed[device.String()] = ticket, 1, 1
				}
				batch, err := store.plainBatch(userlog.UserID(uuid.New()), s.write)
				if err != nil {
					t.Fatal(err)
				}
				s.batch, saves[i] = batch, s
				driver += driverBytes(batch)
			}
			used := (heap() - before + int64(driver)) / users
			reserved := acks.Load().Bytes / users
			runtime.KeepAlive(saves)
			t.Logf("RESULT | acks of one user | devices=%d | reserved=%d used=%d share=%.0f%%", count, reserved, used, 100*float64(used)/float64(reserved))
			if used > reserved {
				t.Errorf("acks take %d bytes, but only %d are reserved", used, reserved)
			}
			if used*3 < reserved {
				t.Errorf("acks take %d bytes, and %d are reserved, which is far too much", used, reserved)
			}
		})
	}
}

// heap returns the bytes that are in use.
func heap() int64 {
	runtime.GC()
	runtime.GC() // what the first one has only marked
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return int64(m.HeapAlloc)
}

// driverBytes is what the driver makes of a batch: statements with their values,
// and the frame, whose buffer can be twice as large. It cannot be measured without
// a connection; see executeBatch in the driver.
func driverBytes(b *gocql.Batch) (bytes int) {
	const statement, value, text = 64, 48 + 16, 36
	for _, e := range b.Entries {
		bytes += statement + len(e.Args)*(value+2*text)
	}
	return bytes
}
