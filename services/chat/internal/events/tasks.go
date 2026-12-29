package events

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
)

const (
	topicCopies     = "chat.copies"
	topicCopyRetry  = "chat.copies.retry"
	topicReceipts   = "chat.receipts"
	topicGroups     = "group.events"
	topicMediaLinks = "chat.media-links"
	topicPush       = "notify.push"
)

// NewProducer makes the client that sends. It connects in the background.
func NewProducer(brokers []string, instance string) (*kgo.Client, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ClientID(instance),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProduceRequestTimeout(produceWait),
		kgo.RecordDeliveryTimeout(produceWait),
	)
	if err != nil {
		return nil, fmt.Errorf("kafka producer: %w", err)
	}
	return client, nil
}

const (
	// Tasks that can be given directly do not wait longer for Kafka.
	reportWait = 2 * time.Second
	// After a failure they do not ask Kafka at all for this long.
	kafkaRest = 5 * time.Second
	// Then one Send has this long to find out whether Kafka works.
	kafkaLook = reportWait + time.Second
	// One direct try takes no longer, once it has begun.
	giveLimit = 15 * time.Second
)

var (
	errKafkaSlow  = errors.New("Kafka does not answer in time")
	errKafkaRests = errors.New("Kafka has just failed")
)

// Tasks sends the tasks of the logs. It implements actor.TaskSender.
type Tasks struct {
	producer Producer
	tel      *telemetry.Telemetry

	// Set by Connect.
	direct  *fanout
	members Members
	offsets *Offsets
	tries   chan struct{} // one place for each Give that is running: as many as calls

	mu     sync.Mutex
	restTo time.Time // no task with Report goes to Kafka before; zero: Kafka works
}

// NewTasks makes a sender. Give and Passed need Connect.
func NewTasks(p Producer, tel *telemetry.Telemetry) *Tasks {
	return &Tasks{producer: p, tel: tel}
}

// Connect gives the sender what it needs for Give and Passed. It is a step of its
// own because the logs need the sender first. Call it before the first task.
func (t *Tasks) Connect(d FanoutDeps, o *Offsets) {
	t.direct, t.members, t.offsets = newFanout(d, "direct"), d.Members, o
	t.tries = make(chan struct{}, max(1, d.Calls))
}

// Send implements actor.TaskSender. Kafka gets the tasks in order, and Send waits
// for all of them, but not long for those with Report: the caller can give them.
// If Kafka gets one later all the same, that does no harm.
func (t *Tasks) Send(ctx context.Context, u userlog.UserID, tasks []userlog.Task) (map[string]actor.Place, error) {
	short, cancel := context.WithTimeout(ctx, reportWait)
	defer cancel()
	type answer struct {
		task  int
		place actor.Place
		err   error
	}
	answers := make(chan answer, len(tasks)) // an answer that comes too late blocks nobody
	errs := make([]error, len(tasks))
	waiting := map[int]bool{}
	rests := slices.ContainsFunc(tasks, func(t userlog.Task) bool { return t.Report }) && t.kafkaRests()
	for i, task := range tasks {
		r, err := record(u, task)
		if err == nil && task.Report && rests {
			err = errKafkaRests
		}
		if err != nil {
			errs[i] = err
			continue
		}
		limit := ctx
		if task.Report {
			limit = short
		}
		// Each task continues the trace of the request that made it.
		traced, done := t.tel.StartProduce(t.tel.ContextWithTraceHeaders(limit, task.Trace), r)
		waiting[i] = true
		t.producer.Produce(traced, r, func(sent *kgo.Record, err error) {
			done(err)
			a := answer{task: i, err: err}
			if err == nil {
				a.place = actor.Place{Topic: sent.Topic, Partition: sent.Partition, Offset: sent.Offset}
			}
			answers <- a
		})
	}
	taken := map[string]actor.Place{}
	works, failed, late := false, false, short.Done()
	for len(waiting) > 0 { // the client gives up after produceWait
		select {
		case a := <-answers:
			if !waiting[a.task] {
				continue
			}
			delete(waiting, a.task)
			task := tasks[a.task]
			if errs[a.task] = a.err; a.err == nil {
				taken[task.Key] = a.place
				if task.Report && t.offsets != nil {
					t.offsets.sent(a.place)
				}
			}
			works = works || a.err == nil && task.Report
			failed = failed || a.err != nil && task.Report
		case <-late:
			late = nil
			for i := range waiting {
				if tasks[i].Report {
					delete(waiting, i)
					errs[i], failed = errKafkaSlow, true
				}
			}
		}
	}
	switch {
	case failed && ctx.Err() == nil:
		t.rest(errors.Join(errs...))
	case works && !failed:
		t.works()
	}
	return taken, errors.Join(errs...)
}

// rest stops the use of Kafka for a while. It is logged once for all users.
func (t *Tasks) rest(reason error) {
	now := time.Now()
	t.mu.Lock()
	again := now.Before(t.restTo.Add(kafkaRest))
	t.restTo = now.Add(kafkaRest)
	t.mu.Unlock()
	if !again && t.direct != nil {
		t.direct.log.Warn("Kafka does not take copies and ticks, they are given directly for a while", "err", reason)
	}
}

// kafkaRests says whether tasks with Report must do without Kafka now. When the rest
// is over, one Send finds out whether Kafka works again. The others do not wait for
// that: it can take reportWait.
func (t *Tasks) kafkaRests() bool {
	now := time.Now()
	t.mu.Lock()
	defer t.mu.Unlock()
	if now.Before(t.restTo) {
		return true
	}
	if !t.restTo.IsZero() {
		t.restTo = now.Add(kafkaLook)
	}
	return false
}

func (t *Tasks) works() {
	t.mu.Lock()
	defer t.mu.Unlock()
	if !time.Now().Before(t.restTo.Add(-kafkaLook)) { // not a late answer from before the rest
		t.restTo = time.Time{}
	}
}

// Give implements actor.TaskSender. When there is more to do than this server can,
// the tries wait for a place in the order in which they came, and their time begins
// only then. If the wait counted, each one would get its place when its time is
// nearly over, and nothing would ever get done.
func (t *Tasks) Give(ctx context.Context, _ userlog.UserID, task userlog.Task) (left []string, err error) {
	switch {
	case t.direct == nil:
		return nil, errors.New("not connected to the other servers")
	case task.Left != nil && len(task.Left) == 0:
		return nil, nil
	}
	select {
	case t.tries <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	defer func() { <-t.tries }()
	ctx, cancel := context.WithTimeout(ctx, giveLimit)
	defer cancel()
	switch work := task.Work.(type) {
	case *chatv1.TaskRow_Copy:
		return t.direct.tryCopy(ctx, t.members, copyOf(task, work.Copy), 0)
	case *chatv1.TaskRow_Receipts:
		return t.direct.tryTicks(ctx, []*chatv1.ReceiptBatch{work.Receipts})
	}
	return nil, errors.New("only Kafka can take this task")
}

// Passed implements actor.TaskSender.
func (t *Tasks) Passed(p actor.Place) (passed, known bool) {
	if t.offsets == nil {
		return false, false
	}
	return t.offsets.passed(p)
}

var _ actor.TaskSender = (*Tasks)(nil)

// copyOf is the record of a copy that somebody reports about. The saved one stays
// as it is.
func copyOf(t userlog.Task, saved *chatv1.CopyTask) *chatv1.CopyTask {
	c := proto.CloneOf(saved)
	c.Report, c.AfterMessageId, c.OnlyUserIds = true, t.After, slices.Clone(t.Left)
	return c
}

func record(u userlog.UserID, t userlog.Task) (*kgo.Record, error) {
	var topic, key string
	var event proto.Message
	switch work := t.Work.(type) {
	case *chatv1.TaskRow_Copy:
		topic, key, event = topicCopies, work.Copy.SourceUserId, work.Copy
		if t.Report {
			event = copyOf(t, work.Copy)
		}
	case *chatv1.TaskRow_Receipts:
		topic, key, event = topicReceipts, work.Receipts.ToUserId, work.Receipts
		if t.Report {
			ticks := proto.CloneOf(work.Receipts)
			ticks.Report = true
			event = ticks
		}
	case *chatv1.TaskRow_MediaLink:
		topic, key, event = topicMediaLinks, work.MediaLink.MessageId, work.MediaLink
	case *chatv1.TaskRow_Push:
		topic, key, event = topicPush, u.String(), work.Push.Command
	default:
		return nil, errors.New("a task of an unknown kind")
	}
	value, err := proto.Marshal(event)
	if err != nil {
		return nil, fmt.Errorf("encode a record for %s: %w", topic, err)
	}
	return &kgo.Record{Topic: topic, Key: []byte(key), Value: value}, nil
}
