package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"time"

	"github.com/go-zookeeper/zk"

	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/config"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
)

const ringLimit = time.Minute

// changeRing creates the list of shards, or adds or removes one shard. A server
// must be a candidate for a new shard before it is added.
func changeRing(ctx context.Context, action string, names []string) (err error) {
	var s zooKeeperSettings
	if err := config.Load(&s); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, ringLimit)
	defer cancel()
	session, err := shardroute.Dial(s.Servers, s.Timeout, logging.New(os.Stderr, logging.Options{Service: "chat", Instance: "ring"}))
	if err != nil {
		return err
	}
	defer session.Close()

	if action == "init" {
		err := shardroute.CreateRing(ctx, session, shardIDs(names))
		if !errors.Is(err, zk.ErrNodeExists) {
			return err
		}
		fmt.Println("there is a ring already; nothing was changed")
		return nil
	}
	old, err := shardroute.ReadRing(ctx, session)
	if err != nil {
		return err
	}
	shards, err := withChange(old.Shards(), action, shardroute.ShardID(names[0]))
	if err != nil {
		return err
	}
	return shardroute.ReplaceShards(ctx, session, old, shards)
}

func withChange(shards []shardroute.ShardID, action string, shard shardroute.ShardID) ([]shardroute.ShardID, error) {
	i := slices.Index(shards, shard)
	switch {
	case action == "add" && i >= 0:
		return nil, fmt.Errorf("shard %s is there already", shard)
	case action == "add":
		return append(slices.Clone(shards), shard), nil
	case i < 0:
		return nil, fmt.Errorf("there is no shard %s", shard)
	case len(shards) == 1:
		return nil, errors.New("the last shard cannot be removed")
	}
	return slices.Delete(slices.Clone(shards), i, i+1), nil
}
