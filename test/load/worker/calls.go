package worker

import "github.com/LakshyaBagani/CHAT_WEBSITE/test/load/calls"

func newCalls(p *play) (caller, error) {
	return calls.New(p.world, p.setup.Calls, p.track, p.phones)
}
