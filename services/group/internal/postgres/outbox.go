package postgres

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/group/internal/group"
)

// TopicGroupEvents is the only topic that this service's outbox feeds.
const TopicGroupEvents = "group.events"

// addEvents writes events in the transaction of their change. The group's row
// must be locked, which keeps the events of one group in order.
func (db *DB) addEvents(ctx context.Context, tx pgx.Tx, id group.ID, version int64, now time.Time, events []*group.Event) error {
	for _, event := range events {
		eventID, err := uuid.NewV7()
		if err != nil {
			return fmt.Errorf("event id: %w", err)
		}
		event.Meta = &commonv1.EventMeta{EventId: eventID.String(), OccurredAtMs: now.UnixMilli(), Version: version}
		event.GroupId = id.String()
		payload, err := proto.Marshal(event)
		if err != nil {
			return fmt.Errorf("encode event: %w", err)
		}
		_, err = tx.Exec(ctx, `
			INSERT INTO outbox (event_id, topic, key, payload, headers, created_at)
			VALUES ($1, $2, $3, $4, $5, $6)`,
			eventID, TopicGroupEvents, event.GroupId, payload, db.telemetry.TraceHeaders(ctx), now)
		if err != nil {
			return fmt.Errorf("write event: %w", err)
		}
	}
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
