package events

import (
	"context"

	"github.com/twmb/franz-go/pkg/kgo"
)

// partition knows which records of one partition are finished. Records finish in
// any order, but the offset may only move over finished ones.
type partition struct {
	ctx     context.Context // ends when another consumer has the partition
	lost    context.CancelFunc
	waiting []*kgo.Record // in the order of their offsets
	done    map[int64]bool
}

func newPartition(ctx context.Context) *partition {
	ctx, lost := context.WithCancel(ctx)
	return &partition{ctx: ctx, lost: lost, done: map[int64]bool{}}
}

func (p *partition) start(r *kgo.Record) { p.waiting = append(p.waiting, r) }

// finish returns the last record that can be committed now, or nil.
func (p *partition) finish(r *kgo.Record) *kgo.Record {
	p.done[r.Offset] = true
	var last *kgo.Record
	for len(p.waiting) > 0 && p.done[p.waiting[0].Offset] {
		last = p.waiting[0]
		delete(p.done, last.Offset)
		p.waiting = p.waiting[1:]
	}
	return last
}
