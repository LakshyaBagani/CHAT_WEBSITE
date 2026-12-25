// Package events sends the outbox to Kafka and reads the events of Chat and
// User.
package events

import (
	"context"
	"log/slog"
	"maps"
	"math/rand/v2"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/postgres"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
)

const (
	relayBatch = 100
	relayEvery = time.Second // at the latest, also without a wake-up
	firstWait  = 200 * time.Millisecond
	longestGap = 30 * time.Second
)

// Producer is the part of *kgo.Client that sends.
type Producer interface {
	ProduceSync(ctx context.Context, rs ...*kgo.Record) kgo.ProduceResults
}

// Relay sends the rows of the outbox in order. One server does it at a time.
type Relay struct {
	db        *postgres.DB
	kafka     Producer
	telemetry *telemetry.Telemetry
	log       *slog.Logger
	wake      chan struct{}
}

// NewRelay makes a relay. Run starts it.
func NewRelay(db *postgres.DB, kafka Producer, t *telemetry.Telemetry, log *slog.Logger) *Relay {
	return &Relay{db: db, kafka: kafka, telemetry: t, log: log, wake: make(chan struct{}, 1)}
}

// Wake says that there is a new row. It never blocks.
func (r *Relay) Wake() {
	select {
	case r.wake <- struct{}{}:
	default: // it will look anyway
	}
}

// Run sends until ctx ends.
func (r *Relay) Run(ctx context.Context) {
	for ctx.Err() == nil {
		_, err := r.db.WithLock(ctx, postgres.LockOutbox, r.relay)
		r.telemetry.SetOutboxOldest(time.Time{}) // now another server knows
		if err != nil && ctx.Err() == nil {
			r.log.ErrorContext(ctx, "outbox relay", "err", err)
		}
		sleep(ctx, relayEvery)
	}
}

// relay works while the lock is held. A database error gives the lock back.
func (r *Relay) relay(ctx context.Context, conn *postgres.Conn) error {
	wait := firstWait
	for ctx.Err() == nil {
		rows, err := conn.Outbox(ctx, relayBatch)
		if err != nil {
			return err
		}
		if len(rows) == 0 {
			r.telemetry.SetOutboxOldest(time.Time{})
			select {
			case <-r.wake:
			case <-time.After(relayEvery):
			case <-ctx.Done():
			}
			continue
		}
		r.telemetry.SetOutboxOldest(rows[0].CreatedAt)

		sent, failed := r.send(ctx, rows)
		if len(sent) > 0 {
			if err := conn.DeleteOutbox(context.WithoutCancel(ctx), sent); err != nil {
				return err // they are sent again, with the same event ids
			}
		}
		if failed == nil {
			wait = firstWait
			continue
		}
		if ctx.Err() == nil {
			r.log.WarnContext(ctx, "events wait for Kafka", "count", len(rows)-len(sent), "err", failed)
		}
		sleep(ctx, jitter(wait))
		wait = min(2*wait, longestGap)
	}
	return nil
}

// send returns the rows that Kafka has confirmed. After the first failure of a
// key, its later rows are kept too, so that the last send of a user's events is
// always in order.
func (r *Relay) send(ctx context.Context, rows []postgres.OutboxRow) (sent []int64, failed error) {
	records := make([]*kgo.Record, len(rows))
	done := make(map[*kgo.Record]func(error), len(rows))
	for i, row := range rows {
		records[i] = &kgo.Record{Topic: row.Topic, Key: []byte(row.Key), Value: row.Payload}
		_, done[records[i]] = r.telemetry.StartProduce(
			r.telemetry.ContextWithTraceHeaders(ctx, maps.Clone(row.Headers)), records[i])
	}
	problems := make(map[*kgo.Record]error, len(rows))
	for _, result := range r.kafka.ProduceSync(ctx, records...) { // in order of the answers
		done[result.Record](result.Err)
		problems[result.Record] = result.Err
	}
	stopped := map[string]bool{}
	for i, row := range rows {
		if err := problems[records[i]]; err != nil {
			failed = err
			stopped[row.Key] = true
		}
		if !stopped[row.Key] {
			sent = append(sent, row.ID)
		}
	}
	return sent, failed
}

// jitter makes half of a wait random.
func jitter(d time.Duration) time.Duration { return d/2 + rand.N(d/2) }

func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-time.After(d):
	case <-ctx.Done():
	}
}
