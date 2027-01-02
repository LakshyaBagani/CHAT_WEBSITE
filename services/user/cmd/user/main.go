// Command user is the User service: accounts, login, tokens, devices, profiles,
// blocks and contact matching. "user migrate" brings the database up to date
// and exits.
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

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	mediav1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/media/v1"
	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/account"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/chat"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/device"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/events"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/grpcapi"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/httpapi"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/jobs"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/login"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/media"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/metrics"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/postgres"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/redisstore"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/sms"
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
		err = errors.New("usage: user [migrate]")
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
		kgo.ConsumerGroup(events.GroupMediaEvents),
		kgo.ConsumeTopics(events.TopicMediaEvents),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
	)
	if err != nil {
		return fmt.Errorf("kafka: %w", err)
	}
	defer kafka.Close()
	var relay *events.Relay // the database wakes it, and it reads the database
	db, err := postgres.Open(s.PostgresDSN.Reveal(), t, func(written []*userv1.UserEvent) {
		countRemoved(m, written)
		relay.Wake()
	})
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

	admin := t.NewAdmin(db.Ping)
	codesDeps := login.CodesDeps{DB: db, Demo: s.DemoLogin, Pepper: s.OTPPepper, Metrics: m, Now: time.Now}
	switch s.SMSSender {
	case smsDev:
		outbox := sms.NewDevOutbox(redis, log)
		admin.Handle("GET /dev/otp", outbox)
		codesDeps.SMS = outbox
	case smsVerify:
		codesDeps.Provider = sms.NewVerify(sms.VerifyOptions{
			BaseURL: s.VerifyBaseURL, Service: s.VerifyService, APIKey: s.TwilioKey, APISecret: s.TwilioSecret,
		}, t)
	default:
		codesDeps.SMS = sms.NewTwilio(sms.TwilioOptions{
			BaseURL: s.TwilioBaseURL, AccountSID: s.TwilioAccountSID, AuthToken: s.TwilioAuthToken, From: s.TwilioFrom,
		}, t)
	}
	var chatDevices login.ChatDevices = chat.Fake{Log: log}
	if s.ChatAddr != "" {
		conn, err := dial("chat", s.ChatAddr, t)
		if err != nil {
			return err
		}
		defer func() { _ = conn.Close() }()
		chatDevices = chat.NewDevices(chatv1.NewChatServiceClient(conn), t)
	}
	mediaConn, err := dial("media", s.MediaAddr, t)
	if err != nil {
		return err
	}
	defer func() { _ = mediaConn.Close() }()
	files := media.NewFiles(mediav1.NewMediaServiceClient(mediaConn), t)

	// The service itself.
	keys, err := login.LoadKeys(s.JWTKeysDir, s.AccessTokenTTL)
	if err != nil {
		return err
	}
	acl := account.NewAclSync(db, redis, m, log)
	codes := login.NewCodes(codesDeps)
	sessions := login.NewSessions(keys, s.RefreshKey)
	logins := login.NewService(login.Deps{DB: db, Codes: codes, Sessions: sessions, Chat: chatDevices, Acl: acl, Metrics: m, Log: log, Now: time.Now})
	devices := device.NewService(device.Deps{DB: db, Links: redis, Chat: chatDevices, Sessions: sessions, Now: time.Now})
	accounts := account.NewService(account.Deps{DB: db, Acl: acl, Profiles: redis, Codes: codes, Files: files,
		ContactsPerDay: s.ContactChecksPerDay, Metrics: m, Log: log, Now: time.Now})

	stopping := make(chan struct{})
	web := &http.Server{
		Handler: t.WrapHTTP(httpapi.New(httpapi.Deps{
			Login: logins, Codes: codes, Keys: keys, Devices: devices, Accounts: accounts,
			CookieSecure: s.CookieSecure, Log: log, Stopping: stopping,
		}), httpapi.WaitLink),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      35 * time.Second, // a website waits 25 s for its phone
		IdleTimeout:       2 * time.Minute,
		ErrorLog:          slog.NewLogLogger(log.Handler(), slog.LevelWarn),
	}
	rpc := grpc.NewServer(append(t.ServerOptions(), grpc.MaxConcurrentStreams(maxRPCs))...)
	userv1.RegisterUserServiceServer(rpc, grpcapi.NewServer(db, acl, accounts, log))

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
	background.Go(func() { events.NewConsumer(kafka, logins, t, log).Run(workCtx) })
	background.Go(func() { jobs.Run(workCtx, db, log, jobList(db, acl, devices)) })
	log.InfoContext(ctx, "started")

	select {
	case <-ctx.Done():
		log.InfoContext(ctx, "shutting down")
		admin.Drain()
		time.Sleep(drainFor)
	case err = <-failed:
		admin.Drain()
	}
	close(stopping)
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

func dial(service, addr string, t *telemetry.Telemetry) (*grpc.ClientConn, error) {
	conn, err := grpc.NewClient(addr, append(t.DialOptions(service),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultServiceConfig(`{"loadBalancingConfig":[{"round_robin":{}}]}`))...)
	if err != nil {
		return nil, fmt.Errorf("%s client: %w", service, err)
	}
	return conn, nil
}

func jobList(db *postgres.DB, acl *account.AclSync, devices *device.Service) []jobs.Job {
	return []jobs.Job{
		{Name: "write block lists", Lock: postgres.LockAclRepair, Every: 5 * time.Second, Do: acl.Repair, Otherwise: acl.Observe},
		{Name: "remove devices never used", Lock: postgres.LockNewDevices, Every: time.Minute, Do: devices.RemoveNeverUsed},
		{Name: "remove unused websites", Lock: postgres.LockUnusedDevices, Every: time.Hour, Do: devices.RemoveUnused},
		{Name: "clean up", Lock: postgres.LockCleanup, Every: time.Hour, Do: func(ctx context.Context) error {
			return cleanup(ctx, db, time.Now())
		}},
		{Name: "compare block lists", Lock: postgres.LockAclCompare, Every: 24 * time.Hour, Do: acl.Compare},
	}
}

// cleanup keeps codes for a day, the waits of installs that were quiet for 30
// days no longer, and the contact counts of today.
func cleanup(ctx context.Context, db *postgres.DB, now time.Time) error {
	now = now.UTC()
	today := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC)
	return db.Cleanup(ctx, now.Add(-24*time.Hour), now.AddDate(0, 0, -30), today)
}

func countRemoved(m *metrics.Metrics, written []*userv1.UserEvent) {
	for _, event := range written {
		if removed := event.GetDeviceRemoved(); removed != nil {
			m.DevicesRemoved.WithLabelValues(removed.Reason.String()).Inc()
		}
	}
}
