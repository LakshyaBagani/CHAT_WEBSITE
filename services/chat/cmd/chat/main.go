// Command chat is the Chat service: it saves messages and delivers them.
//
//	chat                       run the service
//	chat migrate               create the tables
//	chat ring init <shard>...  create the list of shards, if there is none
//	chat ring add <shard>      add one shard
//	chat ring remove <shard>   remove one shard
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/access"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/ackbatch"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/cassandra"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/clients"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/cluster"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/deliver"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/events"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/grpcapi"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/metrics"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/redis"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/shard"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/config"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
)

const (
	drainFor     = 2 * time.Second // until callers have seen that /readyz fails
	callsFor     = 5 * time.Second // for running calls at the end
	flushWithin  = 3 * time.Second
	migrateLimit = 5 * time.Minute
	maxStreams   = 1024 // calls at once on one connection
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	var err error
	args := os.Args[1:]
	switch {
	case len(args) == 0:
		err = serve(ctx)
	case len(args) == 1 && args[0] == "migrate":
		err = migrate(ctx)
	case len(args) >= 3 && args[0] == "ring" && args[1] == "init",
		len(args) == 3 && args[0] == "ring" && (args[1] == "add" || args[1] == "remove"):
		err = changeRing(ctx, args[1], args[2:])
	default:
		err = errors.New("usage: chat [migrate | ring init <shard>... | ring add <shard> | ring remove <shard>]")
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func migrate(ctx context.Context) error {
	var s cassandraSettings
	if err := config.Load(&s); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, migrateLimit)
	defer cancel()
	return cassandra.Migrate(ctx, s.Hosts, s.Keyspace)
}

// serve runs the service until ctx ends or a part fails, and then stops
// everything in order.
func serve(ctx context.Context) (err error) {
	s, err := loadSettings(os.LookupEnv)
	if err != nil {
		return err
	}
	logOptions := logging.Options{Service: s.Service, Instance: s.Instance, Level: s.LogLevel}
	tel, err := telemetry.New(ctx, telemetry.Options{Service: s.Service, Instance: s.Instance, Endpoint: s.OTLPEndpoint},
		logging.New(os.Stdout, logOptions))
	if err != nil {
		return err
	}
	defer func() {
		flush, cancel := context.WithTimeout(context.WithoutCancel(ctx), flushWithin)
		defer cancel()
		_ = tel.Shutdown(flush) // without a collector this always fails, and it was logged
	}()
	log := logging.New(os.Stdout, logOptions, tel.LogHandler())
	tel.LogProblems(log, s.LogSlow.Duration())
	m := metrics.New(tel.Registry)

	// Clients. Only Cassandra must be there at the start.
	db, err := cassandra.Open(s.Cassandra.Hosts, s.Cassandra.Keyspace, s.CassandraCalls, tel.Dependency, m)
	if err != nil {
		return err
	}
	defer db.Close()
	db.Hidden = s.Fixes.BlockedTicks || s.Fixes.ExpiredTicks
	redisTLS, err := s.RedisTLS.Config(s.RedisAddr)
	if err != nil {
		return err
	}
	cache := redis.Open(s.RedisAddr, s.RedisPassword, redisTLS, tel.Dependency, tel.SetBreaker)
	defer func() { _ = cache.Close() }()
	producer, err := events.NewProducer(s.KafkaBrokers, s.Instance)
	if err != nil {
		return err
	}
	defer producer.Close()
	users, err := clients.Dial(s.UserAddr, tel.DialOptions("user")...)
	if err != nil {
		return err
	}
	defer func() { _ = users.Close() }()
	groups, err := clients.Dial(s.GroupAddr, tel.DialOptions("group")...)
	if err != nil {
		return err
	}
	defer func() { _ = groups.Close() }()
	pool := func(name string) *clients.Pool {
		return clients.NewPool(func(open bool) { tel.SetBreaker(name, open) }, tel.DialOptions(name)...)
	}
	peers, connections := pool("chat"), pool("connection")
	defer peers.Close()
	defer connections.Close()
	zoo, err := shardroute.Dial(s.ZooKeeper.Servers, s.ZooKeeper.Timeout, log)
	if err != nil {
		return err
	}
	defer zoo.Close()
	watcher := shardroute.NewWatcher(zoo, log)

	// The first failure of any part starts the shutdown. From then on this server
	// must not ask for another shard.
	failed, fail := context.WithCancelCause(ctx)
	defer fail(nil)
	ready := func(ctx context.Context) error {
		if failed.Err() != nil {
			return errors.New("stopping")
		}
		return db.Ping(ctx)
	}

	// The service itself.
	checker := access.NewChecker(cache, users, groups, tel.SetBreaker)
	budget := actor.NewBudget(s.CacheBytes, m)
	tasks := events.NewTasks(producer, tel)
	var acks *ackbatch.Scheduler // one for all shards; nil: each actor decides alone
	if s.AckBatch.On {
		m.Acks = metrics.NewAcks(tel.Registry)
		acks = ackbatch.New(s.AckBatch.config(), time.Now, m.Acks)
		metrics.WatchAcks(tel.Registry, acks.Load)
	}
	var groupLogs *shard.GroupLogs
	if s.GroupLog != groupLogOff {
		groupLogs = &shard.GroupLogs{Actors: s.groupActors(),
			Deps: actor.Deps{Log: db, Plain: cassandra.Groups{Store: db}, Hints: db, Slaves: shard.NewHub(log), Metrics: m, Logger: log}}
	}
	db.GroupProgress = s.GroupLog == groupLogFull
	shards := map[shardroute.ShardID]*shard.Shard{}
	var parts []cluster.Shard
	for _, id := range s.shards() {
		shards[id] = shard.New(id, shardroute.Server{Addr: s.Advertise, Instance: s.Instance}, shard.Deps{
			Actors: s.actors(),
			ActorDeps: actor.Deps{
				Log: db, Plain: db, Hints: db, Devices: deliver.New(connections), Routes: cache,
				Tasks: tasks, Users: checker, Metrics: m, Logger: log, Acks: acks,
				Groups: &actor.SharedGroups{Rows: cassandra.Groups{Store: db}, Stays: checker, Hints: db},
			},
			Groups: groupLogs,
			Budget: budget, Hints: db, Peers: peers, Watcher: watcher, SweepEvery: s.SweepEvery,
			BalanceAfter: s.BalanceAfter, Ready: ready, Metrics: m, Log: log,
		})
		parts = append(parts, shards[id])
	}
	metrics.WatchTasks(tel.Registry, func() (int, float64) { return waitingTasks(shards, time.Now()) })
	router := cluster.NewRouter(s.Advertise, parts, watcher, peers, tel.TraceHeaders)
	router.Metrics = m
	fanout := events.FanoutDeps{Logs: router, Members: checker, Calls: s.FanoutCalls, Fixes: userlog.Fixes(s.Fixes),
		Settler: router, TicksTogether: s.Split.Journal, Metrics: m, Log: log}
	if groupLogs != nil {
		fanout.Groups, fanout.SharedGroups = router, s.GroupLog == groupLogFull
		router.SharedGroups = s.GroupLog == groupLogFull
		router.GroupLogs = func(group userlog.UserID) (*actor.Registry, bool) {
			for _, sh := range shards {
				if logs, ok := sh.Groups(group); ok {
					return logs, true
				}
			}
			return nil, false
		}
	}
	offsets := events.NewOffsets(producer, log)
	tasks.Connect(fanout, offsets)

	consumers, err := newConsumers(s, router, fanout, producer, tel, log)
	if err != nil {
		return err
	}
	stopping := make(chan struct{})
	rpc := grpc.NewServer(append(tel.ServerOptions(),
		grpc.ChainUnaryInterceptor(grpcapi.Protect(log)),
		grpc.MaxConcurrentStreams(maxStreams),
		// Slaves look every 10 seconds whether this server still answers.
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: 5 * time.Second, PermitWithoutStream: true}),
	)...)
	grpcapi.Register(rpc, grpcapi.Deps{
		Router: router, Access: checker, Shards: shards, Trace: tel.TraceHeaders, Metrics: m, Log: log, Stopping: stopping, Journal: s.Split.Journal,
	})
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", s.GRPCAddr)
	if err != nil {
		closeAll(consumers)
		return fmt.Errorf("grpc: %w", err)
	}

	// Groups that stop one after the other.
	group := func() *part { return newPart(context.WithoutCancel(ctx), fail) }
	reading, leading, serving, last := group(), group(), group(), group()
	admin := tel.NewAdmin(db.Ping)
	last.start("admin", func(ctx context.Context) error { return admin.Run(ctx, s.AdminAddr) })
	if acks != nil {
		last.start("acks", acks.Run) // for as long as there are actors
	}
	serving.start("grpc", func(context.Context) error { return rpc.Serve(listener) })
	serving.start("masters", watcher.Run)
	for id, sh := range shards {
		leading.start("shard "+string(id), func(ctx context.Context) error { return sh.Run(ctx, zoo) })
	}
	leading.start("offsets", offsets.Run)
	for _, c := range consumers {
		reading.start("events", c.Run)
	}
	log.InfoContext(ctx, "started", "grpc", s.GRPCAddr, "shards", s.Shards)

	<-failed.Done()
	log.InfoContext(ctx, "stopping")
	admin.Drain()
	time.Sleep(drainFor)
	err = reading.end()
	router.Close() // what the workers have done, while there are actors to tell
	// The shards go before the calls: until another server has taken over, this
	// one can still answer "try again", and afterwards it passes calls on.
	err = errors.Join(err, leading.end())
	close(stopping)
	cut := time.AfterFunc(callsFor, rpc.Stop)
	rpc.GracefulStop()
	cut.Stop()
	err = errors.Join(err, serving.end(), last.end())
	log.InfoContext(ctx, "stopped")
	return err
}

// consumer is an *events.Consumer of any type.
type consumer interface {
	Run(ctx context.Context) error
	Close()
}

func closeAll(consumers []consumer) {
	for _, c := range consumers {
		c.Close()
	}
}

// newConsumers makes one consumer for each topic.
func newConsumers(s settings, router *cluster.Router, fanout events.FanoutDeps, producer events.Producer,
	tel *telemetry.Telemetry, log *slog.Logger,
) (all []consumer, err error) {
	add := func(c consumer, newErr error) {
		if newErr != nil {
			err = errors.Join(err, newErr)
			return
		}
		all = append(all, c)
	}
	brokers, instance, lanes := s.KafkaBrokers, s.Instance, s.EventLanes
	var more []kgo.Opt
	if s.Split.Journal {
		more = events.MissedSoon()
	}
	add(events.NewConsumer(brokers, instance, lanes, events.Copies(fanout, producer, tel), tel, log, more...))
	add(events.NewConsumer(brokers, instance, lanes, events.CopyRetries(fanout, tel), tel, log, more...))
	add(events.NewConsumer(brokers, instance, lanes, events.Receipts(fanout), tel, log, more...))
	add(events.NewConsumer(brokers, instance, lanes, events.Users(router), tel, log, more...))
	add(events.NewConsumer(brokers, instance, lanes, events.Groups(fanout), tel, log, more...))
	if err != nil {
		closeAll(all)
		return nil, err
	}
	return all, nil
}

func waitingTasks(shards map[shardroute.ShardID]*shard.Shard, now time.Time) (waiting int, age float64) {
	for _, sh := range shards {
		n, oldest := sh.Tasks()
		waiting += n
		if !oldest.IsZero() {
			age = max(age, now.Sub(oldest).Seconds())
		}
	}
	return waiting, age
}

// part is a group of goroutines that are stopped together.
type part struct {
	ctx   context.Context
	stop  context.CancelFunc
	fail  context.CancelCauseFunc
	group errgroup.Group
}

func newPart(ctx context.Context, fail context.CancelCauseFunc) *part {
	ctx, stop := context.WithCancel(ctx)
	return &part{ctx: ctx, stop: stop, fail: fail}
}

func (p *part) start(name string, run func(context.Context) error) {
	p.group.Go(func() error {
		err := run(p.ctx)
		if err != nil {
			err = fmt.Errorf("%s: %w", name, err)
			p.fail(err)
		}
		return err
	})
}

// end stops the part and waits for it.
func (p *part) end() error {
	p.stop()
	return p.group.Wait()
}
