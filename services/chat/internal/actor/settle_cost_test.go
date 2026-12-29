package actor

import (
	"context"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/metrics"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

type slowKafka struct{}

func (slowKafka) Send(context.Context, userlog.UserID, []userlog.Task) (map[string]Place, error) {
	return nil, nil
}
func (slowKafka) Give(context.Context, userlog.UserID, userlog.Task) ([]string, error) {
	return nil, nil
}
func (slowKafka) Passed(Place) (passed, known bool) { return false, true }

// openCopies is an actor whose copies are all in Kafka.
func openCopies(n int, now time.Time) *Actor {
	limits := userlog.Limits{MaxTasks: 1 << 20, Split: userlog.Split{Read: true, Tasks: true, Journal: true}}
	r := &Registry{config: Config{Limits: limits, FlushDelay: time.Second}, ctx: context.Background(),
		deps: Deps{Tasks: slowKafka{}, Metrics: metrics.New(prometheus.NewRegistry()), Logger: slog.New(slog.DiscardHandler)}}
	a := newActor(r, userlog.UserID(uuid.New()))
	tasks := map[string]*chatv1.TaskRow{}
	for i := range n {
		tasks[fmt.Sprintf("%016x:00", i+1)] = &chatv1.TaskRow{Work: &chatv1.TaskRow_Copy{Copy: &chatv1.CopyTask{
			Meta: &commonv1.EventMeta{EventId: fmt.Sprint(i)}, Message: &chatv1.Message{MessageId: fmt.Sprint("m", i)},
			Target: &chatv1.CopyTask_Group{Group: &chatv1.GroupCopy{GroupId: "g"}},
		}}}
	}
	a.state = userlog.NewState(a.user, limits, userlog.Static{}, userlog.Loaded{Tasks: tasks}, now)
	a.state.AddJournal(userlog.PlainRows{}, 0, nil, now, now)
	a.noteTasks(now)
	for i, w := range a.delivery.fresh {
		a.awaitReport(w, Place{Offset: int64(i)}, now)
	}
	a.delivery.fresh = nil
	return a
}

// What an event costs must not depend on the number of open tasks.
func BenchmarkEventWithOpenTasks(b *testing.B) {
	for _, n := range []int{10, 1000, 10000} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			now := time.Now()
			a := openCopies(n, now)
			for b.Loop() {
				a.takeSteps(now)
				a.nextTask()
			}
		})
	}
}

// A look into Kafka goes over the records of one user, at most every 5 seconds.
func BenchmarkLookIntoKafka(b *testing.B) {
	for _, n := range []int{10, 1000} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			now := time.Now()
			a := openCopies(n, now)
			for b.Loop() {
				a.delivery.lookAt = now
				a.lookIntoKafka(now.Add(time.Minute))
			}
		})
	}
}

// BenchmarkReports ends all copies, one report each. The number is for all.
func BenchmarkReports(b *testing.B) {
	for _, left := range []int{0, 1} {
		b.Run(fmt.Sprintf("1000 copies, %d left", left), func(b *testing.B) {
			now := time.Now()
			for b.Loop() {
				b.StopTimer()
				a := openCopies(1000, now)
				b.StartTimer()
				for i := range 1000 {
					a.delivery.reports = []Report{{EventID: fmt.Sprint(i), Left: []string{"u"}[:left]}}
					a.takeReports(now)
				}
				for i := range 1000 {
					a.delivery.reports = []Report{{EventID: fmt.Sprint(i)}}
					a.takeReports(now)
				}
				if len(a.delivery.works) != 0 {
					b.Fatal("something is open")
				}
			}
		})
	}
}
