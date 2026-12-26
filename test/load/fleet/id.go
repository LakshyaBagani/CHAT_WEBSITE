package fleet

import (
	"encoding/binary"
	"time"

	"github.com/google/uuid"
)

// A message id is a normal UUIDv7. Its random part says who wrote it and which
// one it is, so that a receiver knows both without asking anybody.
const (
	runBits  = 12
	userBits = 22
	seqBits  = 24
	awayBits = 1
	sumBits  = 62 - userBits - seqBits - awayBits
)

// MaxSeq is how many messages one user can write in a run.
const MaxSeq = 1<<seqBits - 1

// ID is what a message id holds.
type ID struct {
	Run  uint16 // 12 bits, different for each run
	From User
	Seq  uint32 // of this sender, from 1
	At   time.Time
	// Away says that the writer had no connection. The message then arrives late
	// for a reason that is not the backend's speed.
	Away bool
}

func (i ID) away() uint64 {
	if i.Away {
		return 1
	}
	return 0
}

func (i ID) sum() uint64 {
	return mix(uint64(i.Run), uint64(i.From), uint64(i.Seq)<<awayBits|i.away()) >> (64 - sumBits)
}

// String makes the id.
func (i ID) String() string {
	var b [16]byte
	binary.BigEndian.PutUint64(b[:8], uint64(i.At.UnixMilli())<<16|7<<runBits|uint64(i.Run)&(1<<runBits-1))
	binary.BigEndian.PutUint64(b[8:], 2<<62|uint64(i.From)<<(seqBits+awayBits+sumBits)|uint64(i.Seq)<<(awayBits+sumBits)|i.away()<<sumBits|i.sum())
	return uuid.UUID(b).String()
}

// ParseID reads an id. It is false for an id that this tool has not made. Run
// says whether it is one of an earlier run.
func ParseID(text string) (ID, bool) {
	b, err := uuid.Parse(text)
	if err != nil {
		return ID{}, false
	}
	high, low := binary.BigEndian.Uint64(b[:8]), binary.BigEndian.Uint64(b[8:])
	i := ID{
		Run: uint16(high & (1<<runBits - 1)), At: time.UnixMilli(int64(high >> 16)),
		From: User(low << 2 >> (2 + seqBits + awayBits + sumBits)), Seq: uint32(low >> (awayBits + sumBits) & MaxSeq),
		Away: low>>sumBits&1 == 1,
	}
	return i, high>>runBits&0xf == 7 && low>>62 == 2 && low&(1<<sumBits-1) == i.sum()
}
