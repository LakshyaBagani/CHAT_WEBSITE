package postgres

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	mediav1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/media/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/media"
)

// TopicMediaEvents is the only topic that this service's outbox feeds.
const TopicMediaEvents = "media.events"

var outcomeProto = map[media.Outcome]mediav1.TransferOutcome{
	media.Finished: mediav1.TransferOutcome_TRANSFER_OUTCOME_FINISHED,
	media.Skipped:  mediav1.TransferOutcome_TRANSFER_OUTCOME_SKIPPED,
	media.Expired:  mediav1.TransferOutcome_TRANSFER_OUTCOME_EXPIRED,
}

var kindProto = map[media.DeviceKind]commonv1.DeviceKind{
	media.Phone: commonv1.DeviceKind_DEVICE_KIND_PHONE,
	media.Web:   commonv1.DeviceKind_DEVICE_KIND_WEB,
}

// addClosed writes the event transfer_closed in the transaction of the change.
func (t *Tx) addClosed(ctx context.Context, tr media.Transfer, outcome media.Outcome, now time.Time) error {
	id, err := uuid.NewV7()
	if err != nil {
		return fmt.Errorf("event id: %w", err)
	}
	closed := &mediav1.TransferClosed{TransferId: tr.ID.String(), ToDeviceId: tr.To.String(),
		ToKind: kindProto[tr.ToKind], Outcome: outcomeProto[outcome]}
	if tr.From != nil {
		closed.FromDeviceId = tr.From.String()
	}
	payload, err := proto.Marshal(&mediav1.MediaEvent{
		Meta:   &commonv1.EventMeta{EventId: id.String(), OccurredAtMs: now.UnixMilli()},
		UserId: tr.User.String(),
		Change: &mediav1.MediaEvent_TransferClosed{TransferClosed: closed},
	})
	if err != nil {
		return fmt.Errorf("encode event: %w", err)
	}
	_, err = t.tx.Exec(ctx, `
		INSERT INTO outbox (event_id, topic, key, payload, headers, created_at)
		VALUES ($1, $2, $3, $4, $5, $6)`,
		id, TopicMediaEvents, tr.User.String(), payload, t.telemetry.TraceHeaders(ctx), now)
	if err != nil {
		return fmt.Errorf("write event: %w", err)
	}
	t.wrote = true
	return nil
}

// OutboxRow is an event that waits for Kafka.
type OutboxRow struct {
	ID        int64
	Topic     string
	Key       string
	Payload   []byte
	Headers   map[string]string // the trace of the change
	CreatedAt time.Time
}

// Outbox returns the oldest waiting events in order.
func (c *Conn) Outbox(ctx context.Context, limit int) ([]OutboxRow, error) {
	ctx, cancel := context.WithTimeout(ctx, timeLimit)
	defer cancel()
	rows, err := c.conn.Query(ctx, `
		SELECT id, topic, key, payload, headers, created_at FROM outbox ORDER BY id LIMIT $1`, limit)
	if err != nil {
		return nil, fmt.Errorf("postgres: read outbox: %w", err)
	}
	list, err := pgx.CollectRows(rows, pgx.RowToStructByPos[OutboxRow])
	if err != nil {
		return nil, fmt.Errorf("postgres: read outbox: %w", err)
	}
	return list, nil
}

// DeleteOutbox removes events that Kafka has confirmed.
func (c *Conn) DeleteOutbox(ctx context.Context, ids []int64) error {
	ctx, cancel := context.WithTimeout(ctx, timeLimit)
	defer cancel()
	if _, err := c.conn.Exec(ctx, `DELETE FROM outbox WHERE id = ANY($1)`, ids); err != nil {
		return fmt.Errorf("postgres: delete from outbox: %w", err)
	}
	return nil
}
