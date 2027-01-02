package bkstore

import (
	"context"
	"errors"
	"fmt"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
)

// KeepShards saves with which list of shards a namespace is used, and refuses any
// other list after that: each user is in the range of one shard, and nothing moves
// users. The error wraps actor.ErrOtherShards then. It can be repeated.
func KeepShards(ctx context.Context, l Ledgers, namespace, shards string) error {
	path := "/" + namespace + "/shard-list" // a namespace can be "chat", and /chat/shards has the masters
	saved, err := savedShards(ctx, l, path)
	if errors.Is(err, ErrNotThere) {
		saved, err = saveShards(ctx, l, namespace, path, shards)
	}
	if err != nil {
		return err
	}
	if saved != shards {
		return fmt.Errorf("bookkeeper: %w: %s in the namespace %s, and now %s", actor.ErrOtherShards, saved, namespace, shards)
	}
	return nil
}

func savedShards(ctx context.Context, l Ledgers, path string) (string, error) {
	data, _, err := l.Node(ctx, path)
	return string(data), err
}

// saveShards writes the list for a namespace that has no data yet, and returns the
// one that is there afterwards.
func saveShards(ctx context.Context, l Ledgers, namespace, path, shards string) (string, error) {
	there, err := l.List(ctx, map[string]string{"namespace": namespace})
	if err != nil {
		return "", err
	}
	if len(there) == 0 {
		if _, err = l.PutNode(ctx, path, []byte(shards), -1); err == nil {
			return shards, nil
		}
	}
	// Another server was faster, or the answer got lost, or the ledgers are older than the list.
	saved, readErr := savedShards(ctx, l, path)
	if errors.Is(readErr, ErrNotThere) && len(there) > 0 {
		return "", fmt.Errorf("bookkeeper: %w: the namespace %s has %d ledgers and no list", actor.ErrOtherShards, namespace, len(there))
	}
	if readErr != nil {
		return "", errors.Join(err, readErr)
	}
	return saved, nil
}
