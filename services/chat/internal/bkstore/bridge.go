package bkstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/bkstore/bkpb"
)

const (
	bridgeCall    = 15 * time.Second // recovery waits for bookies that do not answer
	bridgeMessage = 32 << 20
)

// Bridge reaches BookKeeper through the Java program in services/chat/bridge, which
// uses the official client.
type Bridge struct {
	conn   *grpc.ClientConn
	client bkpb.LedgersClient
}

// Dial makes a client. It connects when it is used.
func Dial(addr string, more ...grpc.DialOption) (*Bridge, error) {
	options := append([]grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(bridgeMessage)),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: 10 * time.Second, Timeout: 5 * time.Second, PermitWithoutStream: true}),
	}, more...)
	conn, err := grpc.NewClient(addr, options...)
	if err != nil {
		return nil, fmt.Errorf("bookkeeper: bridge: %w", err)
	}
	return &Bridge{conn: conn, client: bkpb.NewLedgersClient(conn)}, nil
}

// Close ends the connection.
func (b *Bridge) Close() error { return b.conn.Close() }

func failed(operation string, err error) error {
	switch status.Code(err) {
	case codes.OK:
		return nil
	case codes.FailedPrecondition:
		return fmt.Errorf("bookkeeper: %s: %w: %w", operation, ErrFenced, err)
	case codes.NotFound:
		return fmt.Errorf("bookkeeper: %s: %w: %w", operation, ErrNotThere, err)
	}
	return fmt.Errorf("bookkeeper: %s: %w", operation, err)
}

// call makes one call with a limit.
func call[A, R any](ctx context.Context, operation string, f func(context.Context, A, ...grpc.CallOption) (R, error), request A) (R, error) {
	ctx, cancel := context.WithTimeout(ctx, bridgeCall)
	defer cancel()
	reply, err := f(ctx, request)
	return reply, failed(operation, err)
}

// Create implements Ledgers.
func (b *Bridge) Create(ctx context.Context, labels map[string]string) (LedgerID, error) {
	reply, err := call(ctx, "create", b.client.Create, &bkpb.CreateRequest{Labels: labels})
	return LedgerID(reply.GetLedger()), err
}

type appender struct {
	stream grpc.BidiStreamingClient[bkpb.AppendRequest, bkpb.AppendReply]
	ledger LedgerID
}

// Append implements Ledgers.
func (b *Bridge) Append(ctx context.Context, l LedgerID) (Appender, error) {
	stream, err := b.client.Append(ctx)
	if err != nil {
		return nil, failed("append", err)
	}
	a := &appender{stream: stream, ledger: l}
	return a, a.Send(nil) // names the ledger
}

func (a *appender) Send(entries [][]byte) error {
	err := a.stream.Send(&bkpb.AppendRequest{Ledger: int64(a.ledger), Entries: entries})
	if errors.Is(err, io.EOF) {
		return nil // Recv has the reason
	}
	return failed("append", err)
}

func (a *appender) Recv() (int64, error) {
	reply, err := a.stream.Recv()
	if errors.Is(err, io.EOF) {
		return 0, fmt.Errorf("bookkeeper: append: the bridge has stopped: %w", io.ErrUnexpectedEOF)
	}
	return reply.GetLastEntry(), failed("append", err)
}

// Seal implements Ledgers.
func (b *Bridge) Seal(ctx context.Context, l LedgerID) error {
	_, err := call(ctx, "seal", b.client.Close, &bkpb.LedgerRequest{Ledger: int64(l)})
	return err
}

// Recover implements Ledgers.
func (b *Bridge) Recover(ctx context.Context, l LedgerID) (last, bytes int64, err error) {
	reply, err := call(ctx, "recover", b.client.Recover, &bkpb.LedgerRequest{Ledger: int64(l)})
	return reply.GetLastEntry(), reply.GetLength(), err
}

// Read implements Ledgers.
func (b *Bridge) Read(ctx context.Context, l LedgerID, last int64, f func(entry int64, data []byte) error) error {
	if last < 0 {
		return nil
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := b.client.Read(ctx, &bkpb.ReadRequest{Ledger: int64(l), To: last})
	if err != nil {
		return failed("read", err)
	}
	next := int64(0)
	for {
		reply, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return failed("read", err)
		}
		for _, e := range reply.Entries {
			if e.Id != next {
				return fmt.Errorf("bookkeeper: read: entry %d instead of %d of ledger %d", e.Id, next, l)
			}
			next++
			if err := f(e.Id, e.Data); err != nil {
				return err
			}
		}
	}
	if next != last+1 {
		return fmt.Errorf("bookkeeper: read: only %d of %d entries of ledger %d", next, last+1, l)
	}
	return nil
}

// Fetch implements Ledgers.
func (b *Bridge) Fetch(ctx context.Context, l LedgerID, entries []int64) ([][]byte, error) {
	reply, err := call(ctx, "fetch", b.client.Fetch, &bkpb.FetchRequest{Ledger: int64(l), Entries: entries})
	if err != nil {
		return nil, err
	}
	if len(reply.Entries) != len(entries) {
		return nil, fmt.Errorf("bookkeeper: fetch: %d of %d entries", len(reply.Entries), len(entries))
	}
	list := make([][]byte, len(entries))
	for i, e := range reply.Entries {
		list[i] = e.Data
	}
	return list, nil
}

// Delete implements Ledgers.
func (b *Bridge) Delete(ctx context.Context, l LedgerID) error {
	_, err := call(ctx, "delete", b.client.Delete, &bkpb.LedgerRequest{Ledger: int64(l)})
	return err
}

// List implements Ledgers.
func (b *Bridge) List(ctx context.Context, labels map[string]string) ([]LedgerInfo, error) {
	reply, err := b.Details(ctx, labels)
	var list []LedgerInfo
	for _, l := range reply {
		list = append(list, LedgerInfo{ID: LedgerID(l.Id), Labels: l.Labels, Bytes: l.Length, Sealed: l.Sealed})
	}
	return list, err
}

// Details is List with everything that BookKeeper says about the ledgers.
func (b *Bridge) Details(ctx context.Context, labels map[string]string) ([]*bkpb.ListReply_Ledger, error) {
	reply, err := call(ctx, "list", b.client.List, &bkpb.ListRequest{Labels: labels})
	return reply.GetLedgers(), err
}

// Bookies names the bookies that take entries, and those that only give them.
func (b *Bridge) Bookies(ctx context.Context) (writable, readOnly []string, err error) {
	reply, err := call(ctx, "check", b.client.Check, &bkpb.CheckRequest{})
	return reply.GetWritable(), reply.GetReadOnly(), err
}

// Node implements Ledgers.
func (b *Bridge) Node(ctx context.Context, path string) ([]byte, int32, error) {
	reply, err := call(ctx, "get_node", b.client.GetNode, &bkpb.NodeRequest{Path: path})
	return reply.GetData(), reply.GetVersion(), err
}

// PutNode implements Ledgers.
func (b *Bridge) PutNode(ctx context.Context, path string, data []byte, version int32) (int32, error) {
	reply, err := call(ctx, "put_node", b.client.PutNode, &bkpb.PutNodeRequest{Path: path, Data: data, Version: version})
	return reply.GetVersion(), err
}

var _ Ledgers = (*Bridge)(nil)
