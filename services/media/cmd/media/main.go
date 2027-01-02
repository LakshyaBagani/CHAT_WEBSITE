// Command media is the Media service: passes for uploads and downloads, how long
// files live, and the way of the chat history to a new device. "media migrate"
// brings the database up to date and exits.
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

	mediav1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/media/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/clients"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/events"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/file"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/grpcapi"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/httpapi"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/jobs"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/metrics"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/postgres"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/reupload"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/storage"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/transfer"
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

	bucketFiles     = "media"
	bucketTransfers = "transfer"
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
		err = errors.New("usage: media [migrate]")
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
	producer, err := kgo.NewClient(
		kgo.SeedBrokers(s.KafkaBrokers...),
		kgo.ClientID(s.Instance),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProduceRequestTimeout(kafkaTimeout),
		kgo.RecordDeliveryTimeout(kafkaTimeout),
	)
	if err != nil {
		return fmt.Errorf("kafka: %w", err)
	}
	defer producer.Close()
	linkReader, err := reader(s, events.GroupMediaLinks, events.TopicMediaLinks)
	if err != nil {
		return err
	}
	defer linkReader.Close()
	userReader, err := reader(s, events.GroupUserEvents, events.TopicUserEvents)
	if err != nil {
		return err
	}
	defer userReader.Close()
	var relay *events.Relay // the database wakes it, and it reads the database
	db, err := postgres.Open(s.PostgresDSN.Reveal(), t, func() { relay.Wake() })
	if err != nil {
		return err
	}
	defer db.Close()
	relay = events.NewRelay(db, producer, t, log)
	objects, err := storage.Open(storage.Options{Endpoint: s.S3Endpoint, PublicEndpoint: s.publicEndpoint, Region: s.S3Region,
		AccessKey: s.S3AccessKey, SecretKey: s.S3SecretKey, UseTLS: s.S3UseTLS}, t)
	if err != nil {
		return err
	}
	userConn, err := clients.Dial("user", s.UserAddr, t)
	if err != nil {
		return err
	}
	defer func() { _ = userConn.Close() }()
	connectionConn, err := clients.Dial("connection", s.ConnectionAddr, t)
	if err != nil {
		return err
	}
	defer func() { _ = connectionConn.Close() }()
	users, connections := clients.NewUsers(userConn, t), clients.NewConnections(connectionConn, t)

	// The service itself.
	files := file.NewService(file.Deps{DB: db, Objects: objects.Bucket(bucketFiles), URLTTL: s.URLTTL, FileTTL: s.FileTTL,
		UnlinkedWait: s.UnlinkedWait, Metrics: m, Log: log, Now: time.Now})
	requests := reupload.NewService(reupload.Deps{DB: db, Devices: users, Notifier: connections, Log: log, Now: time.Now})
	transfers := transfer.NewService(transfer.Deps{DB: db, Objects: objects.Bucket(bucketTransfers), Devices: users,
		Notifier: connections, URLTTL: s.URLTTL, Metrics: m, Log: log, Now: time.Now})

	admin := t.NewAdmin(db.Ping)
	web := &http.Server{
		Handler:           t.WrapHTTP(httpapi.New(httpapi.Deps{Files: files, Requests: requests, Transfers: transfers, Log: log})),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      20 * time.Second,
		IdleTimeout:       2 * time.Minute,
		ErrorLog:          slog.NewLogLogger(log.Handler(), slog.LevelWarn),
	}
	rpc := grpc.NewServer(append(t.ServerOptions(), grpc.MaxConcurrentStreams(maxRPCs))...)
	mediav1.RegisterMediaServiceServer(rpc, grpcapi.NewServer(files, log))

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
	background.Go(func() {
		events.NewConsumer(linkReader, producer, events.HandleLinks(files), t, log).Run(workCtx)
	})
	background.Go(func() {
		events.NewConsumer(userReader, producer, events.HandleUsers(files, transfers), t, log).Run(workCtx)
	})
	background.Go(func() { jobs.Run(workCtx, db, log, jobList(files, requests, transfers)) })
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

// reader makes the client for one topic. The consumer commits by itself.
func reader(s settings, group, topic string) (*kgo.Client, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(s.KafkaBrokers...),
		kgo.ClientID(s.Instance),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
	)
	if err != nil {
		return nil, fmt.Errorf("kafka: %w", err)
	}
	return client, nil
}

func jobList(files *file.Service, requests *reupload.Service, transfers *transfer.Service) []jobs.Job {
	return []jobs.Job{
		{Name: "delete files", Lock: postgres.LockDeleteFiles, Every: time.Minute, Do: files.Clean},
		{Name: "close unused transfers", Lock: postgres.LockTransfers, Every: time.Hour, Do: transfers.Clean},
		{Name: "forget removed messages", Lock: postgres.LockRemoved, Every: time.Minute, Do: files.ForgetRemoved},
		{Name: "forget old requests", Lock: postgres.LockCleanup, Every: time.Hour, Do: requests.Clean},
		{Name: "count waiting parts", Every: 15 * time.Second, Do: transfers.Observe},
	}
}
