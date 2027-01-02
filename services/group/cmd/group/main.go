// Command group is the Group service: groups, members, roles and permissions.
// "group migrate" brings the database up to date and exits.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	groupv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/group/v1"
	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/group/internal/events"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/group/internal/group"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/group/internal/grpcapi"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/group/internal/httpapi"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/group/internal/jobs"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/group/internal/metrics"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/group/internal/postgres"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/group/internal/redisstore"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/group/internal/users"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/config"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
)

const (
	drainFor     = 2 * time.Second  // until the gateway has seen that /readyz fails
	requestsStop = 12 * time.Second // together with drainFor and flushWithin under 25 s
	flushWithin  = 3 * time.Second
	kafkaTimeout = 5 * time.Second
	migrateLimit = 5 * time.Minute
	maxRPCs      = 256 // for each connection
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	var err error
	switch {
	case len(os.Args) == 1:
		err = serve(ctx)
	case len(os.Args) == 2 && os.Args[1] == "migrate":
		err = migrate(ctx)
	default:
		err = errors.New("usage: group [migrate]")
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func migrate(ctx context.Context) error {
	var s struct {
		PostgresDSN logging.Secret `env:"POSTGRES_DSN"`
	}
	if err := config.Load(&s); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, migrateLimit)
	defer cancel()
	return postgres.Migrate(ctx, s.PostgresDSN.Reveal())
}

// serve runs the service until ctx ends, and then shuts it down in order: no
// new requests, finish the running ones, stop the background work, close the
// clients.
func serve(ctx context.Context) (err error) {
	var s settings
	if err := config.Load(&s); err != nil {
		return err
	}
	if err := s.check(); err != nil {
		return fmt.Errorf("config:\n%w", err)
	}
	logOptions := logging.Options{Service: s.Service, Instance: s.Instance, Level: s.LogLevel}
	t, err := telemetry.New(ctx, telemetry.Options{Service: s.Service, Instance: s.Instance, Endpoint: s.OTLPEndpoint, Profiles: s.Profiles},
		logging.New(os.Stdout, logOptions))
	if err != nil {
		return err
	}
	defer func() {
		flush, cancel := context.WithTimeout(context.WithoutCancel(ctx), flushWithin)
		defer cancel()
		if flushErr := t.Shutdown(flush); flushErr != nil {
			fmt.Fprintln(os.Stderr, flushErr) // no collector: not a reason to fail
		}
	}()
	log := logging.New(os.Stdout, logOptions, t.LogHandler())
	t.LogProblems(log, s.LogSlow.Duration())
	m := metrics.New(t.Registry)

	// Clients. None of them connects before it is used.
	kafka, err := kgo.NewClient(
		kgo.SeedBrokers(s.KafkaBrokers...),
		kgo.ClientID(s.Instance),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProduceRequestTimeout(kafkaTimeout),
		kgo.RecordDeliveryTimeout(kafkaTimeout),
		kgo.ConsumerGroup(events.ConsumerGroup),
		kgo.ConsumeTopics(events.TopicUserEvents),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
	)
	if err != nil {
		return fmt.Errorf("kafka: %w", err)
	}
	defer kafka.Close()
	var relay *events.Relay // the database wakes it, and it reads the database
	db, err := postgres.Open(s.PostgresDSN.Reveal(), t, func() { relay.Wake() })
	if err != nil {
		return err
	}
	defer db.Close()
	relay = events.NewRelay(db, kafka, t, log)
	redisTLS, err := s.RedisTLS.Config(s.RedisAddr)
	if err != nil {
		return err
	}
	redis := redisstore.Open(redisstore.Options{Addr: s.RedisAddr, Password: s.RedisPassword, TLS: redisTLS, WaitReplicas: s.WaitReplicas}, t)
	defer func() { _ = redis.Close() }()

	userConn, err := grpc.NewClient(s.UserAddr, append(t.DialOptions("user"),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultServiceConfig(`{"loadBalancingConfig":[{"round_robin":{}}]}`))...)
	if err != nil {
		return fmt.Errorf("user client: %w", err)
	}
	defer func() { _ = userConn.Close() }()

	// The service itself.
	acl := group.NewAclSync(db, redis, m, log)
	acl.JoinTimes = s.JoinTimes
	groups := group.NewService(group.Deps{Store: db, Acl: acl, Users: users.NewClient(userv1.NewUserServiceClient(userConn), t),
		MaxMembers: s.MaxGroupMembers, Metrics: m, Now: time.Now})

	admin := t.NewAdmin(db.Ping)
	web := &http.Server{
		Handler:           t.WrapHTTP(httpapi.New(groups, httpapi.Options{JoinTimes: s.JoinTimes}, log)),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second, // the gateway waits 10 s
		IdleTimeout:       2 * time.Minute,
		ErrorLog:          slog.NewLogLogger(log.Handler(), slog.LevelWarn),
	}
	rpc := grpc.NewServer(append(t.ServerOptions(), grpc.MaxConcurrentStreams(maxRPCs))...)
	groupv1.RegisterGroupServiceServer(rpc, grpcapi.NewServer(acl, db, db, log))

	webListener, err := net.Listen("tcp", s.HTTPAddr)
	if err != nil {
		return fmt.Errorf("http: %w", err)
	}
	rpcListener, err := net.Listen("tcp", s.GRPCAddr)
	if err != nil {
		return errors.Join(fmt.Errorf("grpc: %w", err), webListener.Close())
	}

	// failed gets at most one error from each of the three servers.
	failed := make(chan error, 3)
	var servers, background sync.WaitGroup
	adminCtx, stopAdmin := context.WithCancel(context.WithoutCancel(ctx))
	defer stopAdmin()
	servers.Go(func() {
		if err := admin.Run(adminCtx, s.AdminAddr); err != nil {
			failed <- err
		}
	})
	servers.Go(func() {
		if err := web.Serve(webListener); !errors.Is(err, http.ErrServerClosed) {
			failed <- fmt.Errorf("http: %w", err)
		}
	})
	servers.Go(func() {
		if err := rpc.Serve(rpcListener); err != nil {
			failed <- fmt.Errorf("grpc: %w", err)
		}
	})
	workCtx, stopWork := context.WithCancel(context.WithoutCancel(ctx))
	defer stopWork()
	background.Go(func() { relay.Run(workCtx) })
	background.Go(func() { events.NewConsumer(kafka, groups, t, log).Run(workCtx) })
	background.Go(func() { jobs.Run(workCtx, db, log, jobList(acl, groups)) })
	log.InfoContext(ctx, "started")

	select {
	case <-ctx.Done():
		log.InfoContext(ctx, "shutting down")
		admin.Drain()
		time.Sleep(drainFor)
	case err = <-failed:
		admin.Drain()
	}
	stopServers(web, rpc)
	stopWork()
	background.Wait()
	stopAdmin()
	servers.Wait()
	return err
}

// stopServers lets running requests finish, and cuts them off if they take too
// long.
func stopServers(web *http.Server, rpc *grpc.Server) {
	ctx, cancel := context.WithTimeout(context.Background(), requestsStop)
	defer cancel()
	var both sync.WaitGroup
	both.Go(func() {
		if web.Shutdown(ctx) != nil {
			_ = web.Close()
		}
	})
	both.Go(func() {
		defer context.AfterFunc(ctx, rpc.Stop)()
		rpc.GracefulStop()
	})
	both.Wait()
}

func jobList(acl *group.AclSync, groups *group.Service) []jobs.Job {
	return []jobs.Job{
		{Name: "write member lists", Lock: postgres.LockAclRepair, Every: 5 * time.Second, Do: acl.Repair, Otherwise: acl.Observe},
		{Name: "compare member lists", Lock: postgres.LockAclCompare, Every: 24 * time.Hour, Do: acl.Compare},
		{Name: "remove deleted accounts", Lock: postgres.LockAccounts, Every: 24 * time.Hour, Do: groups.RemoveDeleted},
	}
}
