// Command notification is the Notification service: pushes to phones that are
// not connected, push tokens and mutes. "notification migrate" brings the database up to date and exits.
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

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	groupv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/group/v1"
	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/apns"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/chat"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/devpush"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/events"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/fcm"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/httpapi"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/metrics"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/names"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/notification"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/postgres"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/provider"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/redisstore"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/config"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
)

const (
	drainFor     = 2 * time.Second  // until the gateway has seen that /readyz fails
	requestsStop = 12 * time.Second // together with drainFor and flushWithin under 25 s
	flushWithin  = 3 * time.Second
	migrateLimit = 5 * time.Minute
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
		err = errors.New("usage: notification [migrate]")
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

	// Clients. None of them connects before it is used.
	db, err := postgres.Open(s.PostgresDSN.Reveal(), t)
	if err != nil {
		return err
	}
	defer db.Close()
	redisTLS, err := s.RedisTLS.Config(s.RedisAddr)
	if err != nil {
		return err
	}
	redis := redisstore.Open(redisstore.Options{Addr: s.RedisAddr, Password: s.RedisPassword, TLS: redisTLS}, t)
	defer func() { _ = redis.Close() }()
	userConn, err := dial("user", s.UserAddr, t)
	if err != nil {
		return err
	}
	defer func() { _ = userConn.Close() }()
	groupConn, err := dial("group", s.GroupAddr, t)
	if err != nil {
		return err
	}
	defer func() { _ = groupConn.Close() }()
	chatConn, err := dial("chat", s.ChatAddr, t)
	if err != nil {
		return err
	}
	defer func() { _ = chatConn.Close() }()

	// The service itself.
	admin := t.NewAdmin(db.Ping)
	senders, err := newSenders(s, admin, t)
	if err != nil {
		return err
	}
	deps := notification.Deps{
		Phones: db, Seen: redis, Senders: senders, Metrics: metrics.New(t.Registry), Log: log, Now: time.Now,
		Names: names.New(userv1.NewUserServiceClient(userConn), groupv1.NewGroupServiceClient(groupConn), t, log, time.Now),
	}
	mutes := notification.NewMuteSync(db, chat.NewLog(chatv1.NewChatServiceClient(chatConn), t), log, time.Now)
	phones := notification.NewSettings(db, mutes.Wake, time.Now)
	web := &http.Server{
		Handler:           t.WrapHTTP(httpapi.New(phones, log, time.Now)),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second, // the gateway waits 10 s
		IdleTimeout:       2 * time.Minute,
		ErrorLog:          slog.NewLogLogger(log.Handler(), slog.LevelWarn),
	}

	// A consumer that is running closes its own client.
	messages, err := events.NewConsumer(s.KafkaBrokers, s.Instance, events.Messages(notification.NewPusher(deps)), t, log)
	if err != nil {
		return err
	}
	calls, err := events.NewConsumer(s.KafkaBrokers, s.Instance, events.Calls(notification.NewPusher(deps)), t, log)
	if err != nil {
		messages.Close()
		return err
	}
	users, err := events.NewConsumer(s.KafkaBrokers, s.Instance, events.Users(phones), t, log)
	if err != nil {
		messages.Close()
		calls.Close()
		return err
	}
	listener, err := net.Listen("tcp", s.HTTPAddr)
	if err != nil {
		messages.Close()
		calls.Close()
		users.Close()
		return fmt.Errorf("http: %w", err)
	}

	// failed gets at most one error from each of the two servers.
	failed := make(chan error, 2)
	var servers, background sync.WaitGroup
	adminCtx, stopAdmin := context.WithCancel(context.WithoutCancel(ctx))
	defer stopAdmin()
	servers.Go(func() {
		if err := admin.Run(adminCtx, s.AdminAddr); err != nil {
			failed <- err
		}
	})
	servers.Go(func() {
		if err := web.Serve(listener); !errors.Is(err, http.ErrServerClosed) {
			failed <- fmt.Errorf("http: %w", err)
		}
	})
	workCtx, stopWork := context.WithCancel(context.WithoutCancel(ctx))
	defer stopWork()
	background.Go(func() { messages.Run(workCtx) })
	background.Go(func() { calls.Run(workCtx) })
	background.Go(func() { users.Run(workCtx) })
	background.Go(func() { mutes.Run(workCtx) })
	background.Go(func() { notification.NewCleanup(db, log, time.Now).Run(workCtx) })
	log.InfoContext(ctx, "started", "push_sender", s.PushSender)

	select {
	case <-ctx.Done():
		log.InfoContext(ctx, "shutting down")
		admin.Drain()
		time.Sleep(drainFor)
	case err = <-failed:
		admin.Drain()
	}
	stopWeb(web)
	stopWork()
	background.Wait()
	stopAdmin()
	servers.Wait()
	return err
}

func dial(name, addr string, t *telemetry.Telemetry) (*grpc.ClientConn, error) {
	conn, err := grpc.NewClient(addr, append(t.DialOptions(name),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultServiceConfig(`{"loadBalancingConfig":[{"round_robin":{}}]}`))...)
	if err != nil {
		return nil, fmt.Errorf("%s client: %w", name, err)
	}
	return conn, nil
}

// newSenders makes the sender for each kind of phone. The one for development
// shows its pushes at /dev/pushes on the admin port.
func newSenders(s settings, admin *telemetry.Admin, t *telemetry.Telemetry) (map[notification.Platform]notification.Sender, error) {
	if s.PushSender == pushDev {
		outbox := devpush.NewOutbox(time.Now)
		admin.Handle("GET /dev/pushes", outbox)
		return map[notification.Platform]notification.Sender{
			notification.Android: outbox.For(notification.Android),
			notification.IOS:     outbox.For(notification.IOS),
		}, nil
	}
	credentials, err := os.ReadFile(s.FCMCredentialsFile)
	if err != nil {
		return nil, fmt.Errorf("FCM_CREDENTIALS_FILE: %w", err)
	}
	key, err := os.ReadFile(s.APNSKeyFile)
	if err != nil {
		return nil, fmt.Errorf("APNS_KEY_FILE: %w", err)
	}
	google, err := fcm.New(s.FCMBaseURL, credentials, provider.NewClient(), time.Now)
	if err != nil {
		return nil, err
	}
	apple, err := apns.New(apns.Options{BaseURL: s.APNSBaseURL, Key: key, KeyID: s.APNSKeyID, TeamID: s.APNSTeamID, Topic: s.APNSTopic},
		provider.NewClient(), time.Now)
	if err != nil {
		return nil, err
	}
	return map[notification.Platform]notification.Sender{
		notification.Android: provider.Guard("fcm", google, t),
		notification.IOS:     provider.Guard("apns", apple, t),
	}, nil
}

// stopWeb lets running requests finish, and cuts them off if they take too long.
func stopWeb(web *http.Server) {
	ctx, cancel := context.WithTimeout(context.Background(), requestsStop)
	defer cancel()
	if web.Shutdown(ctx) != nil {
		_ = web.Close()
	}
}
