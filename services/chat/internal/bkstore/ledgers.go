// Package bkstore keeps the logs of the Chat service in Apache BookKeeper. It is
// the only place where messages are saved.
//
// The users of one shard make one Range. A range is a state in memory and the
// list of all changes that made it, which is in ledgers. One writer at a time
// adds changes, and a change counts only when BookKeeper has it on the disks of a
// quorum. Whoever opens a range after that fences the ledgers of the last writer,
// so that it cannot add anything any more, and applies all changes again.
//
// A ledger can only be deleted as a whole. So from time to time the range writes
// a checkpoint, which is its whole state without what people wrote, and then
// deletes each older ledger as soon as nobody needs any content in it.
package bkstore

import (
	"context"
	"errors"
)

// LedgerID names a ledger in BookKeeper.
type LedgerID int64

var (
	// ErrFenced means that somebody else owns the ledger or the node now.
	ErrFenced = errors.New("another owner has taken over")
	// ErrNotThere means that there is no such ledger or node.
	ErrNotThere = errors.New("not there")
)

// Appender adds entries to one ledger, in order.
type Appender interface {
	// Send passes entries on. The first one of a ledger has the number 0.
	Send(entries [][]byte) error
	// Recv waits until more entries are on the disks of a quorum, and returns the
	// number of the last one. After an error nothing is known about the others.
	Recv() (last int64, err error)
}

// LedgerInfo describes a ledger.
type LedgerInfo struct {
	ID     LedgerID
	Labels map[string]string
	Bytes  int64 // once it is sealed
	Sealed bool
}

// Ledgers is what a range needs of BookKeeper and of its ZooKeeper.
type Ledgers interface {
	Create(ctx context.Context, labels map[string]string) (LedgerID, error)
	// Append opens the ledger that Create has made. ctx ends the Appender.
	Append(ctx context.Context, l LedgerID) (Appender, error)
	// Seal closes a ledger that this program has written.
	Seal(ctx context.Context, l LedgerID) error
	// Recover fences a ledger, seals it, and returns the number of its last entry,
	// or -1, and its size.
	Recover(ctx context.Context, l LedgerID) (last, bytes int64, err error)
	// Read calls f for all entries up to last.
	Read(ctx context.Context, l LedgerID, last int64, f func(entry int64, data []byte) error) error
	// Fetch reads single entries that are saved, in the order of entries.
	Fetch(ctx context.Context, l LedgerID, entries []int64) ([][]byte, error)
	Delete(ctx context.Context, l LedgerID) error
	List(ctx context.Context, labels map[string]string) ([]LedgerInfo, error)

	// Node reads a node of ZooKeeper. ErrNotThere: there is none.
	Node(ctx context.Context, path string) (data []byte, version int32, err error)
	// PutNode changes a node that still has this version; -1: that is not there
	// yet. ErrFenced: it has changed. After any other error it may be saved.
	PutNode(ctx context.Context, path string, data []byte, version int32) (newVersion int32, err error)
}
