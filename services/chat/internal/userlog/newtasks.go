package userlog

import "slices"

// Seen says which tasks the caller of NewTasks knows already. The zero value: none.
type Seen struct {
	saved, tick string
	groups      bool // the tasks of groups that were open at the first call
}

// NewTasks returns the unfinished tasks that were added since the call that
// returned seen, in order. Unlike Tasks it does not look at the others: a user can
// have many tasks open. seen must come from the same State.
func (s *State) NewTasks(seen Seen) ([]Task, Seen) {
	var list []Task
	// A later change always has higher seqs, so its keys are higher too.
	from, known := slices.BinarySearch(s.taskKeys, seen.saved)
	if known {
		from++
	}
	for _, key := range s.taskKeys[from:] {
		if !s.finished[key] {
			list = append(list, Task{Key: key, TaskRow: s.tasks[key]})
		}
		seen.saved = key
	}
	rounds := s.journal.rounds.rounds
	first := len(rounds)
	for first > 0 && rounds[first-1].open[0].Key > seen.tick {
		first--
	}
	for _, round := range rounds[first:] {
		list = append(list, round.open...)
		seen.tick = round.open[len(round.open)-1].Key
	}
	fresh := s.groups.fresh
	if first := !seen.groups; first {
		fresh, seen.groups = sortedKeys(s.groups.tasks), true
	}
	s.groups.fresh = nil
	for _, key := range fresh {
		if t, open := s.groups.tasks[key]; open {
			list = append(list, t.Task)
		}
	}
	return list, seen
}
