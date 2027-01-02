package simulation

import (
	"slices"
	"time"
)

// checkHistory links a new phone for each of the users when all others have everything.
// It must get every message that was sent by him or to him.
func (w *world) checkHistory(users []string) {
	w.t.Helper()
	phones := map[string]*device{}
	for _, u := range users {
		phones[u] = w.addDevice(u, false, w.delays(delay{10 * time.Millisecond, 100 * time.Millisecond}))
		w.connect(phones[u])
	}
	time.Sleep(5 * time.Minute)
	w.mu.Lock()
	defer w.mu.Unlock()
	missing, there := 0, 0
	for _, m := range w.sent {
		if m.at == nil {
			continue
		}
		for u, d := range phones {
			if u != m.sender && u != m.chat && !slices.Contains(w.groups[m.chat], u) {
				continue
			}
			if d.came[m.id] == 0 {
				missing++
				w.suspect(m.id + " " + d.id)
			} else {
				there++
			}
		}
	}
	if missing > 0 || there == 0 {
		w.t.Errorf("new phones have %d messages from before, and %d are missing", there, missing)
	}
}
