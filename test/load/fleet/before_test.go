package fleet

import (
	"encoding/binary"
	"hash/fnv"
	"runtime"
	"testing"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
)

// The numbers were made with the code before there were runs with phases. The old
// profiles must keep each message, each group and each worker, so that their
// results can be compared. They were made on ARM, as the fleet is. Break250 has random
// waves, and those are not the same on another kind of processor.
func TestOldProfilesStayAsTheyWere(t *testing.T) {
	want := map[string]uint64{
		plan.Pair: 0x5878d12bc22f8204, plan.Small: 0xc47fb850b4530821, plan.Pilot: 0xff28bfb62c5b8925,
		plan.Core: 0x1e25f9282d409a0, plan.Climb: 0x991d24da29bfca92, plan.Break250: 0x3f76f9d7ec6fa5f8,
	}
	for profile, sum := range want {
		t.Run(profile, func(t *testing.T) {
			if profile == plan.Break250 && runtime.GOARCH != "arm64" {
				t.Skipf("NOT RUN on %s: a plan with random waves can only be compared on arm64, where its fingerprint was made", runtime.GOARCH)
			}
			s, _ := shape(t, profile)
			h := fnv.New64a()
			put := func(values ...int) {
				for _, v := range values {
					_ = binary.Write(h, binary.LittleEndian, int64(v))
				}
			}
			for _, users := range []int{2, 3, 4, 10, 49, 50, 60, 300, 499, 500, 5000, 47_111, s.Users} {
				if users > s.Users {
					continue
				}
				for _, senders := range []int{1, users / 5, users / 2, users} {
					for skew := NoSkew; skew <= HugeGroups; skew++ {
						for n := range uint64(3000) {
							m, ok := s.Next(n*n*7+n, users, senders, 0, skew)
							put(int(m.From), int(m.To), int(m.Group), m.Bytes)
							if !ok {
								put(-1)
							}
						}
					}
				}
			}
			for u := range s.Accounts() {
				put(s.Owner(User(u)))
			}
			for g := range s.Groups() {
				for _, u := range s.Members(Group(g)) {
					put(int(u))
				}
			}
			if got := h.Sum64(); got != sum {
				t.Errorf("%s: %#x, want %#x", profile, got, sum)
			}
		})
	}
}
