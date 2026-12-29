package simulation

import (
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Kafka forgets: it has confirmed a record, and loses it before a consumer has
// read it. The numbers of the others stay, so a consumer goes past the place where
// it was. A task of today counts as finished when Kafka has it, so its copy or
// tick is lost for good: only the journal survives this.

// forget loses the records for which which is true, wherever they wait. It returns
// how many. w.mu is held.
func (w *world) forget(why string, which func(*kgo.Record) bool) (n int) {
	lose := func(r *kgo.Record) {
		if !w.dropped[r] && which(r) {
			w.dropped[r] = true
			n++
		}
	}
	for _, r := range w.held {
		lose(r)
	}
	for _, t := range w.topics {
		for _, p := range t.parts {
			for _, r := range p.records[p.marked:] {
				lose(r)
			}
		}
	}
	if n > 0 {
		w.n["forgotten by Kafka"] += n
		w.noted(event{what: "kafka", fault: why})
	}
	return n
}

// forgetTopic loses everything of a topic that nobody has read.
func (w *world) forgetTopic(topic string) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.forget("loses topic "+topic, func(r *kgo.Record) bool { return r.Topic == topic })
}

// forgetBefore loses everything older than a moment that nobody has read, like a
// broker that starts with an old copy of its disk.
func (w *world) forgetBefore(at time.Time) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.forget("loses what is older than a moment", func(r *kgo.Record) bool { return r.Timestamp.Before(at) })
}

// forgetNext loses the next n records of a topic as soon as they are confirmed.
func (w *world) forgetNext(topic string, n int) { w.set(func() { w.loseNext[topic] += n }) }

// kept returns the records that Kafka still has. w.mu is held.
func (w *world) kept(list []*kgo.Record) (kept []*kgo.Record) {
	for _, r := range list {
		if !w.dropped[r] {
			kept = append(kept, r)
		}
	}
	return kept
}

// forgetEnd takes the unread end of each partition of a topic away, so that the
// next records get the same numbers again: a broker without the newest records has
// become the leader.
func (w *world) forgetEnd(topic string) (n int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, p := range w.topics[topic].parts {
		n += len(p.records) - p.taken
		p.records = p.records[:p.taken]
	}
	if n > 0 {
		w.n["forgotten by Kafka"] += n
		w.noted(event{what: "kafka", fault: "loses the end of topic " + topic})
	}
	return n
}
