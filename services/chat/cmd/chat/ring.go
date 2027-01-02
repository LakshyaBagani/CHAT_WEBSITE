package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/go-zookeeper/zk"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/bkstore"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/config"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
)

const ringLimit = time.Minute

type ringSettings struct {
	ZooKeeper zooKeeperSettings
	Bridge    string `env:"BK_BRIDGE"`
	Namespace string `env:"BK_NAMESPACE"`
}

// makeRing creates the list of shards. It cannot be changed afterwards: the users
// of a shard are in the ledgers of that shard, and nothing moves them.
func makeRing(ctx context.Context, names []string) error {
	var s ringSettings
	if err := config.Load(&s); err != nil {
		return err
	}
	if err := checkNamespace(s.Namespace); err != nil {
		return err
	}
	wanted, err := shardroute.NewRing(0, shardroute.DefaultVNodes, shardIDs(names))
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, ringLimit)
	defer cancel()
	session, err := shardroute.Dial(s.ZooKeeper.Servers, s.ZooKeeper.Timeout, logging.New(os.Stderr, logging.Options{Service: "chat", Instance: "ring"}))
	if err != nil {
		return err
	}
	defer session.Close()
	bridge, err := bkstore.Dial(s.Bridge)
	if err != nil {
		return err
	}
	defer func() { _ = bridge.Close() }()

	// First the one that is there, so that a wrong list leaves no trace anywhere.
	there, err := sameRing(ctx, session, wanted)
	if err != nil {
		return err
	}
	if err := bkstore.KeepShards(ctx, bridge, s.Namespace, wanted.String()); err != nil {
		return err
	}
	if !there {
		err := shardroute.CreateRing(ctx, session, wanted.Shards())
		if err == nil {
			return nil
		}
		if !errors.Is(err, zk.ErrNodeExists) {
			return err
		}
		if _, err := sameRing(ctx, session, wanted); err != nil { // somebody was faster
			return err
		}
	}
	fmt.Println("there is the same ring already; nothing was changed")
	return nil
}

// sameRing looks whether there is a ring. Another one than the wanted is an error.
func sameRing(ctx context.Context, session *shardroute.Session, wanted *shardroute.Ring) (there bool, err error) {
	ring, err := shardroute.ReadRing(ctx, session)
	if errors.Is(err, shardroute.ErrNoRing) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if ring.String() != wanted.String() {
		return true, fmt.Errorf("the ring is %s and cannot become %s: nothing moves the users of a shard", ring, wanted)
	}
	return true, nil
}
