package shardroute

import (
	"context"
	"errors"
	"fmt"

	"github.com/go-zookeeper/zk"
)

// ErrNoRing means that the ring has not been created yet.
var ErrNoRing = errors.New("shardroute: no ring")

// The functions below are for the operator's tool. Servers never change the
// ring.

// ReadRing returns the ring as it is now.
func ReadRing(ctx context.Context, s *Session) (*Ring, error) {
	n, err := readNode(ctx, s, ringPath)
	if err != nil {
		return nil, fmt.Errorf("shardroute: %w", err)
	}
	if !n.exists {
		return nil, ErrNoRing
	}
	return decodeRing(n.version, n.data)
}

// CreateRing writes the first ring. If there is one already, it changes nothing
// and returns an error that wraps zk.ErrNodeExists.
func CreateRing(ctx context.Context, s *Session, shards []ShardID) error {
	ring, err := NewRing(0, DefaultVNodes, shards)
	if err != nil {
		return err
	}
	data, err := ring.encode()
	if err != nil {
		return err
	}
	if err := createNode(ctx, s, "/chat", nil); err != nil {
		return fmt.Errorf("shardroute: %w", err)
	}
	if _, err := call(ctx, s, func(c *zk.Conn) (string, error) {
		return c.Create(ringPath, data, 0, zk.WorldACL(zk.PermAll))
	}); err != nil {
		return fmt.Errorf("shardroute: create ring: %w", err)
	}
	return nil
}

// ReplaceShards writes a new list of shards. old is the ring that the change is
// based on: if someone else has changed the ring since then, nothing happens
// and the error wraps zk.ErrBadVersion.
func ReplaceShards(ctx context.Context, s *Session, old *Ring, shards []ShardID) error {
	ring, err := NewRing(old.Version, old.VNodes, shards)
	if err != nil {
		return err
	}
	data, err := ring.encode()
	if err != nil {
		return err
	}
	if _, err := call(ctx, s, func(c *zk.Conn) (*zk.Stat, error) {
		return c.Set(ringPath, data, old.Version)
	}); err != nil {
		return fmt.Errorf("shardroute: change ring: %w", err)
	}
	return nil
}
