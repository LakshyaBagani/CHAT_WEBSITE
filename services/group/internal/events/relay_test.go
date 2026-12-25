package events

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/group/internal/postgres"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
)

// fakeKafka refuses the values in fails, and answers in reverse order.
type fakeKafka struct{ fails []string }

func (f fakeKafka) ProduceSync(_ context.Context, records ...*kgo.Record) (results kgo.ProduceResults) {
	for _, r := range slices.Backward(records) {
		var err error
		if slices.Contains(f.fails, string(r.Value)) {
			err = errors.New("refused")
		}
		results = append(results, kgo.ProduceResult{Record: r, Err: err})
	}
	return results
}

func TestRelayKeepsTheOrderOfEachGroup(t *testing.T) {
	tel, err := telemetry.New(t.Context(), telemetry.Options{Service: "group"}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	rows := []postgres.OutboxRow{
		{ID: 1, Key: "a", Payload: []byte("a1")},
		{ID: 2, Key: "b", Payload: []byte("b1")},
		{ID: 3, Key: "a", Payload: []byte("a2")},
		{ID: 4, Key: "a", Payload: []byte("a3")},
		{ID: 5, Key: "b", Payload: []byte("b2")},
	}
	for name, tt := range map[string]struct {
		fails []string
		sent  []int64
	}{
		"all sent":          {nil, []int64{1, 2, 3, 4, 5}},
		"middle of a fails": {[]string{"a2"}, []int64{1, 2, 5}}, // a3 is sent again after a2
		"first ones fail":   {[]string{"a1", "b1"}, nil},
	} {
		t.Run(name, func(t *testing.T) {
			sent, failed := NewRelay(nil, fakeKafka{tt.fails}, tel, slog.New(slog.DiscardHandler)).send(t.Context(), rows)
			if !slices.Equal(sent, tt.sent) || (failed != nil) != (tt.fails != nil) {
				t.Errorf("send() = %v, %v, want %v", sent, failed, tt.sent)
			}
		})
	}
}
