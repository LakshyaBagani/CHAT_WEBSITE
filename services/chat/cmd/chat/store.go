package main

import (
	"log/slog"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/bkstore"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
)

const (
	// retention is the longest time that a message stays: exactly 30 days, also after everybody has it.
	retention = 30 * 24 * time.Hour
	copies    = 3 // of each entry
)

// rangeOptions are the settings for the logs of one shard.
func (s *settings) rangeOptions(id shardroute.ShardID, masters *shardroute.Watcher, index *bkstore.Index, m *bkstore.Metrics, log *slog.Logger) bkstore.Options {
	b := s.BookKeeper
	return bkstore.Options{
		Namespace: b.Namespace, Name: string(id), Owner: s.Instance, Log: log, Metrics: m, Index: index,
		Epoch: func() int64 {
			if master, ok := masters.Table().Master(id); ok && master.Addr == s.Advertise {
				return master.Epoch
			}
			return 0
		},
		Retention: retention, SingleChanges: b.Single, CacheBytes: b.CacheBytes,
		InFlight: b.InFlight, RotateBytes: b.RotateBytes, RotateEvery: b.RotateEvery, CheckpointBytes: b.CheckpointBytes, CheckpointEvery: b.CheckpointEvery,
		CheckpointRatio: b.CheckpointRatio, CopyRate: b.CopyRate, CopyFollow: b.CopyFollow, CheckRate: b.CheckRate,
	}
}
