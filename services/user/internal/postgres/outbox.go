package postgres

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/user"
)

// TopicUserEvents is the only topic that this service's outbox feeds.
const TopicUserEvents = "user.events"

// addEvent writes an event in the transaction of its change. The user's row
// must be locked, which keeps the events of one user in order.
func (t *Tx) addEvent(ctx context.Context, u user.ID, now time.Time, event *userv1.UserEvent) error {
	id, err := uuid.NewV7()
	if err != nil {
		return fmt.Errorf("event id: %w", err)
	}
	var version int64
	if err := t.tx.QueryRow(ctx, `SELECT acl_version FROM users WHERE id = $1`, u).Scan(&version); err != nil {
		return fmt.Errorf("event version: %w", err)
	}
	event.Meta = &commonv1.EventMeta{EventId: id.String(), OccurredAtMs: now.UnixMilli(), Version: version}
	event.UserId = u.String()
	payload, err := proto.Marshal(event)
	if err != nil {
		return fmt.Errorf("encode event: %w", err)
	}
	_, err = t.tx.Exec(ctx, `
		INSERT INTO outbox (event_id, topic, key, payload, headers, created_at)
		VALUES ($1, $2, $3, $4, $5, $6)`,
		id, TopicUserEvents, u.String(), payload, t.telemetry.TraceHeaders(ctx), now)
	if err != nil {
		return fmt.Errorf("write event: %w", err)
	}
	t.events = append(t.events, event)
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
