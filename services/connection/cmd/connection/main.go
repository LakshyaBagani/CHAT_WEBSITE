// Command connection holds the WebSockets of the apps.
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
	"syscall"
	"time"

	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/connection/internal/clients"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/connection/internal/connection"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/connection/internal/events"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/connection/internal/grpcapi"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/connection/internal/httpapi"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/connection/internal/redis"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/connection/internal/token"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/config"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/lane"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
)

const zooKeeperTimeout = 10 * time.Second

// stopTimes are the steps of a shutdown. Together they stay under 25 seconds.
type stopTimes struct {
	notice time.Duration // /readyz fails, so that no new connections come
	spread time.Duration // the sockets are closed over this time
	total  time.Duration
}

func main() {
	var s settings
	err := config.Load(&s)
	if err == nil {
		err = s.check()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	if err := run(ctx, s, stopTimes{notice: 2 * time.Second, spread: 10 * time.Second, total: 24 * time.Second}); err != nil {
		slog.New(slog.NewJSONHandler(os.Stderr, nil)).Error("stopped", "service", s.Service, "err", err)
		os.Exit(1)
	}
}

// run starts everything, waits until ctx ends or a part fails, and stops
// everything in order.
func run(ctx context.Context, s settings, times stopTimes) error {
	options := logging.Options{Service: s.Service, Instance: s.Instance, Level: s.LogLevel}
	tel, err := telemetry.New(ctx, telemetry.Options{
		Service: s.Service, Instance: s.Instance, Endpoint: s.OTLPEndpoint, Profiles: s.Profiles,
	}, logging.New(os.Stdout, options))
	if err != nil {
		return err
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer cancel()
		_ = tel.Shutdown(ctx) // without a collector this always fails, and it was logged
	}()
	log := logging.New(os.Stdout, options, tel.LogHandler())
	tel.LogProblems(log, s.LogSlow.Duration())

	zoo, err := shardroute.Dial(s.ZooKeeper, zooKeeperTimeout, log)
	if err != nil {
		return err
	}
	defer zoo.Close()
	watcher := shardroute.NewWatcher(zoo, log)
	masters := clients.NewMasters(watcher)

	redisTLS, err := s.RedisTLS.Config(s.RedisAddr)
	if err != nil {
		return err
	}
	store := redis.New(s.RedisAddr, s.RedisPassword.Reveal(), redisTLS, tel.Dependency, tel.SetBreaker)
	defer store.Close()
	chat := clients.NewChat(masters, tel.SetBreaker, tel.DialOptions("chat")...)
	if s.Lanes {
		chat.UseLanes(func(conn *grpc.ClientConn) *lane.Client {
			return lane.NewClient(conn, clients.Manners(s.LanesAckWait), tel.LaneClient("chat"))
		})
	}
	defer chat.Close()
	presence, err := clients.NewPresence(s.PresenceAddr, tel.SetBreaker, tel.DialOptions("presence")...)
	if err != nil {
		return err
	}
	defer presence.Close()
	call, err := clients.NewCall(s.CallAddr, tel.SetBreaker, tel.DialOptions("call")...)
	if err != nil {
		return err
	}
	defer call.Close()
	peers := clients.NewPeers(tel.SetBreaker, tel.DialOptions("connection")...)
	defer peers.Close()

	server := connection.NewServer(s.connection(), connection.Deps{
		Routes:  redis.NewRoutes(store, time.Now),
		Limiter: redis.NewLimiter(store, time.Now, s.MessagesPerMinute, connection.MessageBurst),
		Tokens:  token.NewVerifier(s.JWKSURL, &http.Client{Timeout: 5 * time.Second}, time.Now),
		Masters: masters, Chat: chat, Presence: presence, Call: call, Peers: peers,
	}, connection.NewRegistry(s.MaxConns), connection.NewMetrics(tel.Registry), tel.Tracer(), log)

	consumer, err := events.NewConsumer(s.KafkaBrokers, server, tel, log)
	if err != nil {
		return err
	}

	httpServer := &http.Server{
		Handler:           tel.WrapHTTP(httpapi.New(server, s.AllowedOrigins, log)),
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       time.Minute,
		ErrorLog:          slog.NewLogLogger(log.Handler(), slog.LevelWarn),
	}
	grpcServer := grpc.NewServer(append(tel.ServerOptions(), grpc.ChainUnaryInterceptor(grpcapi.Recover(log)))...)
	lanes := lane.NewServer(grpcServer, tel.LaneServer(), grpcapi.Recover(log)) // it costs nothing when nobody uses it
	grpcapi.Register(lanes, server)

	// Both ports are open before /readyz can answer.
	httpListener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", s.HTTPAddr)
	if err != nil {
		consumer.Close()
		return fmt.Errorf("http: %w", err)
	}
	grpcListener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", s.GRPCAddr)
	if err != nil {
		consumer.Close()
		return errors.Join(fmt.Errorf("grpc: %w", err), httpListener.Close())
	}
	// Ready does not depend on Redis: new connections work without it.
	admin := tel.NewAdmin(nil)

	// Three groups that stop one after the other. The first failure of any part
	// starts the shutdown.
	failed, fail := context.WithCancelCause(ctx)
	defer fail(nil)
	start := func(g *errgroup.Group, name string, f func() error) {
		g.Go(func() error {
			err := f()
			if err != nil {
				err = fmt.Errorf("%s: %w", name, err)
				fail(err)
			}
			return err
		})
	}
	var servers, background, last errgroup.Group
	backgroundCtx, stopBackground := context.WithCancel(context.WithoutCancel(ctx))
	defer stopBackground()
	lastCtx, stopLast := context.WithCancel(context.WithoutCancel(ctx))
	defer stopLast()

	start(&last, "admin", func() error { return admin.Run(lastCtx, s.AdminAddr) })
	start(&background, "watcher", func() error { return watcher.Run(backgroundCtx) })
	start(&background, "masters", func() error { return masters.Run(backgroundCtx) })
	start(&background, "refresher", func() error { return server.RunRefresher(backgroundCtx) })
	start(&background, "events", func() error { return consumer.Run(backgroundCtx) })
	start(&servers, "grpc", func() error { return grpcServer.Serve(grpcListener) })
	start(&servers, "http", func() error {
		if err := httpServer.Serve(httpListener); !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	})
	log.InfoContext(ctx, "started", "http", s.HTTPAddr, "grpc", s.GRPCAddr)

	<-failed.Done()
	log.InfoContext(ctx, "stopping")
	stopping, cancel := context.WithTimeout(context.WithoutCancel(ctx), times.total)
	defer cancel()
	admin.Drain()
	select {
	case <-time.After(times.notice):
	case <-stopping.Done():
	}
	// Shutdown knows nothing of WebSockets, so it is quick. Drain closes those.
	err = httpServer.Shutdown(stopping)
	if drainErr := server.Drain(stopping, times.spread); drainErr != nil {
		err = errors.Join(err, fmt.Errorf("not all connections ended: %w", drainErr))
	}
	stopBackground()
	err = errors.Join(err, background.Wait())
	stopCalls := context.AfterFunc(stopping, grpcServer.Stop)
	lanes.Stop()
	grpcServer.GracefulStop()
	stopCalls()
	lanes.Wait()
	err = errors.Join(err, servers.Wait())
	stopLast()
	err = errors.Join(err, last.Wait())
	log.InfoContext(ctx, "stopped")
	return err
}
