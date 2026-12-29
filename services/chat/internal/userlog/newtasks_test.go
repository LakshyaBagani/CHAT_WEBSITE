package userlog

import (
	"slices"
	"testing"
	"time"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
)

func TestNewTasksComeOnce(t *testing.T) {
	s := NewState(UserID{1}, Limits{}, Static{}, Loaded{}, time.Unix(0, 0))
	round := func(upTo int64, ids ...string) {
		var tasks []Task
		for _, id := range ids {
			tasks = append(tasks, Task{TaskRow: &chatv1.TaskRow{Work: &chatv1.TaskRow_Receipts{
				Receipts: &chatv1.ReceiptBatch{Meta: &commonv1.EventMeta{EventId: id}},
			}}})
		}
		s.journal.rounds.add(upTo, tasks)
	}
	var seen Seen
	expect := func(want ...string) {
		t.Helper()
		var tasks []Task
		tasks, seen = s.NewTasks(seen)
		var got []string
		for _, task := range tasks {
			got = append(got, task.Key)
		}
		if !slices.Equal(got, want) {
			t.Errorf("got %q, want %q", got, want)
		}
	}
	tick := func(upTo int64, id string) string { return "~" + SeqKey(upTo) + ":" + id }

	expect()
	s.putTask(taskKey(1, 0), &chatv1.TaskRow{})
	s.putTask(taskKey(1, 1), &chatv1.TaskRow{})
	s.finished[taskKey(1, 1)] = true
	round(1, "a", "b")
	expect(taskKey(1, 0), tick(1, "a"), tick(1, "b"))
	expect()
	round(2, "a")
	s.putTask(taskKey(3, 0), &chatv1.TaskRow{}) // its key is below those of the ticks
	expect(taskKey(3, 0), tick(2, "a"))
	s.deleteTask(taskKey(1, 0))
	s.deleteTask(taskKey(3, 0))
	s.journal.rounds.finish(tick(2, "a"))
	expect()
	s.putTask(taskKey(4, 0), &chatv1.TaskRow{})
	round(5, "c")
	expect(taskKey(4, 0), tick(5, "c"))
	seen = Seen{}
	expect(taskKey(4, 0), tick(1, "a"), tick(1, "b"), tick(5, "c"))
}
