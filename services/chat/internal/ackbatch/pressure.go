package ackbatch

// The memory for the whole way of an ack: ticket, lists and map while it waits,
// and in the write the numbers and the arguments of the statements. It is reserved
// when the ack comes in, so that saving it and trying again never need more. Later
// acks of the same device only raise its number. TestMemoryOfAcks measures it.
const (
	userBytes   = 7 << 10
	deviceBytes = 1 << 10
)

// Budgets that make sense. With MinBytes there is room for 128 users.
const (
	MinBytes = 1 << 20
	MaxBytes = 1 << 40
)

func need(newUser, newDevice bool) (bytes int64) {
	if newUser {
		bytes += userBytes
	}
	if newDevice {
		bytes += deviceBytes
	}
	return bytes
}

// level says how full the memory is.
type level int

const (
	calm      level = iota
	draining        // a batch is due as soon as a place is free
	throttled       // and new messages are refused
)

func (l level) String() string { return [...]string{"calm", "draining", "throttled"}[l] }

// marks are the numbers of bytes at which the level changes. A level ends well
// below the mark at which it began, so that it does not go up and down all the
// time.
type marks struct {
	drain, drainEnds       int64
	throttle, throttleEnds int64
}

func newMarks(limit int64) marks {
	share := func(percent int64) int64 { return (limit*percent + 99) / 100 } // rounded up
	return marks{drain: share(70), drainEnds: share(60), throttle: share(90), throttleEnds: share(80)}
}

func (m marks) next(now level, bytes int64) level {
	switch {
	case bytes >= m.throttle, now == throttled && bytes >= m.throttleEnds:
		return throttled
	case bytes >= m.drain, now > calm && bytes >= m.drainEnds:
		return draining
	}
	return calm
}

// press sets the level for the bytes that are in use, or that would be.
func (s *Scheduler) press(bytes int64) {
	next := s.marks.next(s.level, bytes)
	if next == s.level {
		return
	}
	s.level = next
	s.throttled.Store(next == throttled)
	s.m.LevelChanges.WithLabelValues(next.String()).Inc()
}
