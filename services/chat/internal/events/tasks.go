package events

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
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

// Tasks sends the tasks of the logs. It implements actor.TaskSender.
type Tasks struct {
	producer Producer
	tel      *telemetry.Telemetry
}

// NewTasks makes a sender.
func NewTasks(p Producer, tel *telemetry.Telemetry) *Tasks { return &Tasks{p, tel} }

// Send implements actor.TaskSender. Kafka gets the tasks in order, and Send
// waits for all of them.
func (t *Tasks) Send(ctx context.Context, u userlog.UserID, tasks []userlog.Task) ([]string, error) {
	var wg sync.WaitGroup
	errs := make([]error, len(tasks))
	for i, task := range tasks {
		r, err := record(u, task.TaskRow)
		if err != nil {
			errs[i] = err
			continue
		}
		// Each task continues the trace of the request that made it.
		traced, done := t.tel.StartProduce(t.tel.ContextWithTraceHeaders(ctx, task.Trace), r)
		wg.Add(1)
		t.producer.Produce(traced, r, func(_ *kgo.Record, err error) {
			defer wg.Done()
			done(err)
			errs[i] = err
		})
	}
	wg.Wait() // the client gives up after produceWait
	var sent []string
	for i, err := range errs {
		if err == nil {
			sent = append(sent, tasks[i].Key)
		}
	}
	return sent, errors.Join(errs...)
}

func record(u userlog.UserID, t *chatv1.TaskRow) (*kgo.Record, error) {
	var topic, key string
	var event proto.Message
	switch work := t.Work.(type) {
	case *chatv1.TaskRow_Copy:
		topic, key, event = topicCopies, work.Copy.SourceUserId, work.Copy
	case *chatv1.TaskRow_Receipts:
		topic, key, event = topicReceipts, work.Receipts.ToUserId, work.Receipts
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
