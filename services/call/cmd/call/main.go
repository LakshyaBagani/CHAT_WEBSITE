// Command call rings, connects and ends calls.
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

	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/call/internal/call"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/call/internal/clients"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/call/internal/events"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/call/internal/grpcapi"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/call/internal/httpapi"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/call/internal/redis"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/call/internal/turn"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/config"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
)

// stopTimes are the steps of a shutdown. After them the work behind answered
// requests may take 8 seconds. Together they stay under 25 seconds.
type stopTimes struct {
	notice   time.Duration // /readyz fails, so that no new requests come
	requests time.Duration // running requests may finish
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
	if err := run(ctx, s, stopTimes{notice: 2 * time.Second, requests: 5 * time.Second}); err != nil {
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

	// Clients. None of them connects before it is used.
	redisTLS, err := s.RedisTLS.Config(s.RedisAddr)
	if err != nil {
		return err
	}
	store := redis.New(s.RedisAddr, s.RedisPassword.Reveal(), redisTLS, tel.Dependency, tel.SetBreaker)
	defer func() { _ = store.Close() }() // nothing uses it any more
	connections, err := clients.NewConnection(s.ConnectionAddr, tel.SetBreaker, tel.DialOptions("connection")...)
	if err != nil {
		return err
	}
	defer connections.Close()
	users, err := clients.NewUser(s.UserAddr, tel.SetBreaker, tel.DialOptions("user")...)
	if err != nil {
		return err
	}
	defer users.Close()
	groups, err := clients.NewGroup(s.GroupAddr, tel.SetBreaker, tel.DialOptions("group")...)
	if err != nil {
		return err
	}
	defer groups.Close()
	chat, err := clients.NewChat(s.ChatAddr, tel.SetBreaker, tel.DialOptions("chat")...)
	if err != nil {
		return err
	}
	defer chat.Close()
	pushes, err := events.NewPushes(s.KafkaBrokers, tel, time.Now)
	if err != nil {
		return err
	}
	defer pushes.Close()
	rooms := clients.NewLiveKit(clients.LiveKitOptions{
		URL: s.LiveKitURL, PublicURL: s.LiveKitPublicURL, Key: s.LiveKitKey, Secret: s.LiveKitSecret,
	}, tel.SetBreaker, tel.Dependency)

	service := call.NewService(call.Deps{
		Store: redis.NewStore(store), ACLs: redis.NewACLs(store), People: users, Groups: groups,
		Sender: connections, Pusher: pushes, Missed: chat, Rooms: rooms, Relay: turn.New(s.TurnURLs, s.TurnSecret),
	}, call.Limits{RingFor: s.RingFor, MaxPeople: s.MaxCallPeople, MaxRingMembers: s.MaxRingMembers},
		time.Now, call.NewMetrics(tel.Registry), log)

	// Servers. The ports are open before /readyz can answer.
	rpc := grpc.NewServer(append(tel.ServerOptions(), grpc.ChainUnaryInterceptor(grpcapi.Recover(log)))...)
	grpcapi.Register(rpc, service, log)
	web := &http.Server{
		Handler:           tel.WrapHTTP(httpapi.New(service, s.LiveKitKey, s.LiveKitSecret, log)),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second, // the gateway waits 10 s
		IdleTimeout:       2 * time.Minute,
		ErrorLog:          slog.NewLogLogger(log.Handler(), slog.LevelWarn),
	}
	var listen net.ListenConfig
	rpcListener, err := listen.Listen(ctx, "tcp", s.GRPCAddr)
	if err != nil {
		return fmt.Errorf("grpc: %w", err)
	}
	webListener, err := listen.Listen(ctx, "tcp", s.HTTPAddr)
	if err != nil {
		return errors.Join(fmt.Errorf("http: %w", err), rpcListener.Close())
	}
	consumer, err := events.NewConsumer(s.KafkaBrokers, service, tel, log)
	if err != nil {
		return errors.Join(err, rpcListener.Close(), webListener.Close())
	}
	admin := tel.NewAdmin(store.Ping)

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
	var requests, background, last errgroup.Group
	backgroundCtx, stopBackground := context.WithCancel(context.WithoutCancel(ctx))
	defer stopBackground()
	lastCtx, stopLast := context.WithCancel(context.WithoutCancel(ctx))
	defer stopLast()

	start(&last, "admin", func() error { return admin.Run(lastCtx, s.AdminAddr) })
	start(&background, "events", func() error { return consumer.Run(backgroundCtx) })
	start(&background, "timers", func() error { return service.Run(backgroundCtx) })
	start(&requests, "grpc", func() error { return rpc.Serve(rpcListener) })
	start(&requests, "http", func() error {
		if err := web.Serve(webListener); !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	})
	log.InfoContext(ctx, "started", "grpc", s.GRPCAddr, "http", s.HTTPAddr)

	<-failed.Done()
	log.InfoContext(ctx, "stopping")
	admin.Drain()
	time.Sleep(times.notice)
	stopServers(web, rpc, times.requests)
	err = requests.Wait()
	stopBackground()
	err = errors.Join(err, background.Wait())
	service.Wait()
	stopLast()
	err = errors.Join(err, last.Wait())
	log.InfoContext(ctx, "stopped")
	return err
}

// stopServers lets running requests finish, and cuts them off if they take too
// long.
func stopServers(web *http.Server, rpc *grpc.Server, within time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), within)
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
