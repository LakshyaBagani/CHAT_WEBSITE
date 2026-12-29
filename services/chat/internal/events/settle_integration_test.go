//go:build integration

package events

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/testkit"
)

// A copy goes through a real Kafka: the worker reports who is left, Kafka says
// that the record is done, and the master gives the copy itself.
func TestReportsThroughKafka(t *testing.T) {
	brokers := []string{testkit.Kafka(t)}
	client, err := NewProducer(brokers, "test")
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	made, err := kadm.NewClient(client).CreateTopics(t.Context(), 4, 1, nil, topicCopies, topicReceipts)
	if err == nil {
		err = made.Error()
	}
	if err != nil {
		t.Fatal(err)
	}
	us := ids(3)
	sender, slow := us[0], us[2]
	l := newLogs(slow)
	d, reports := reporting(l, listOf(us...))
	offsets := NewOffsets(client, quiet)
	tasks := NewTasks(client, tel())
	tasks.Connect(d, offsets)
	worker, err := NewConsumer(brokers, "worker", 4, Copies(d, client, tel()), tel(), quiet)
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(t.Context())
	var running sync.WaitGroup
	defer running.Wait()
	defer stop()
	running.Go(func() { _ = offsets.Run(ctx) })

	task := copyTask("1", groupCopy(sender))
	owner := userlog.UserID(uuid.MustParse(sender))
	taken, err := tasks.Send(t.Context(), owner, []userlog.Task{task})
	if err != nil {
		t.Fatal(err)
	}
	wait := func(what string, ok func() bool) {
		t.Helper()
		for end := time.Now().Add(40 * time.Second); !ok(); time.Sleep(50 * time.Millisecond) {
			if time.Now().After(end) {
				t.Fatalf("not in time: %s", what)
			}
		}
	}
	wait("Kafka says that nobody has read it", func() bool {
		passed, known := tasks.Passed(taken["1"])
		if passed {
			t.Fatal("passed without a worker")
		}
		return known
	})
	running.Go(func() { _ = worker.Run(ctx) })
	wait("Kafka says that it is done", func() bool { passed, _ := tasks.Passed(taken["1"]); return passed })
	done := reports.take()
	if len(done) != 1 || done[0].EventId != task.GetCopy().Meta.EventId {
		t.Fatalf("reports %v", done)
	}
	same(t, "left", done[0].LeftUserIds, []string{slow})
	l.mu.Lock()
	l.down[slow] = false
	l.mu.Unlock()
	task.Left = done[0].LeftUserIds
	if left, err := tasks.Give(t.Context(), owner, task); err != nil || len(left) != 0 {
		t.Errorf("left %v: %v", left, err)
	}
	same(t, "got it", l.users(), us[1:])
}

// killable is a network that can be cut off, as when a server is killed: Kafka
// hears nothing any more, not even that a connection has ended.
type killable struct {
	mu    sync.Mutex
	conns []net.Conn
	dead  bool
}

func (k *killable) dial(ctx context.Context, network, addr string) (net.Conn, error) {
	conn, err := (&net.Dialer{}).DialContext(ctx, network, addr)
	k.mu.Lock()
	defer k.mu.Unlock()
	if err == nil && k.dead {
		_ = conn.Close()
		err = errors.New("killed")
	}
	k.conns = append(k.conns, conn)
	return conn, err
}

func (k *killable) kill() {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.dead = true
	for _, c := range k.conns {
		if c != nil {
			_ = c.Close()
		}
	}
}

// The records of a server that was killed go to another one soon.
func TestAKilledWorkersRecords(t *testing.T) {
	brokers := []string{testkit.Kafka(t)}
	const topic, partitions = "test", 6
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if _, err := kadm.NewClient(client).CreateTopic(t.Context(), partitions, 1, nil, topic); err != nil {
		t.Fatal(err)
	}
	handled := make(chan string, 1000)
	ctx, stop := context.WithCancel(t.Context())
	var running sync.WaitGroup
	defer running.Wait()
	defer stop()
	work := func(name string, more ...kgo.Opt) {
		c, err := NewConsumer(brokers, name, 4, Topic[string]{
			Name: topic, Group: "test", Decode: func(value []byte) (string, error) { return string(value), nil },
			Handle: func(context.Context, []string) error { handled <- name; return nil },
		}, tel(), quiet, append(MissedSoon(), more...)...)
		if err != nil {
			t.Fatal(err)
		}
		running.Go(func() { _ = c.Run(ctx) })
	}
	// round writes a record to each partition and returns who has handled them.
	round := func(within time.Duration) map[string]int {
		t.Helper()
		for i := range int32(partitions) {
			if err := client.ProduceSync(t.Context(), &kgo.Record{Topic: topic, Partition: i, Value: []byte("x")}).FirstErr(); err != nil {
				t.Fatal(err)
			}
		}
		by, end := map[string]int{}, time.After(within)
		for range partitions {
			select {
			case name := <-handled:
				by[name]++
			case <-end:
				t.Fatalf("after %v only these were handled: %v", within, by)
			}
		}
		return by
	}
	var network killable
	work("killed", kgo.Dialer(network.dial))
	round(30 * time.Second)
	work("other")
	for end := time.Now().Add(30 * time.Second); len(round(30*time.Second)) < 2; time.Sleep(time.Second) {
		if time.Now().After(end) {
			t.Fatal("the two do not share the partitions")
		}
	}
	network.kill()
	start := time.Now()
	by := round(20 * time.Second)
	t.Logf("all records were handled %.1f s after the kill: %v", time.Since(start).Seconds(), by)
}
