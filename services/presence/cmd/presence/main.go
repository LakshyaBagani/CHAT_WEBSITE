// Command presence knows who is online, last seen and typing.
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

	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/presence/internal/clients"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/presence/internal/events"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/presence/internal/grpcapi"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/presence/internal/presence"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/presence/internal/redis"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/config"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
)

// stopTimes are the steps of a shutdown. Together they stay under 25 seconds.
type stopTimes struct {
	notice time.Duration // /readyz fails, so that no new calls come
	calls  time.Duration // running calls may finish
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
	if err := run(ctx, s, stopTimes{notice: 2 * time.Second, calls: 5 * time.Second}); err != nil {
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
	owners, err := clients.NewOwners(s.UserAddr, s.GroupAddr, tel.SetBreaker, tel.DialOptions)
	if err != nil {
		return err
	}
	defer owners.Close()

	service := presence.NewService(presence.Deps{
		Store: redis.NewStore(store, s.TTL), ACLs: redis.NewACLs(store), Owners: owners, Sender: connections,
	}, time.Now, s.TypingMaxInFlight, presence.NewMetrics(tel.Registry), log)

	server := grpc.NewServer(append(tel.ServerOptions(), grpc.ChainUnaryInterceptor(grpcapi.Recover(log)))...)
	grpcapi.Register(server, service)
	// Open before /readyz can answer.
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", s.GRPCAddr)
	if err != nil {
		return fmt.Errorf("grpc: %w", err)
	}
	consumer, err := events.NewConsumer(s.KafkaBrokers, service, tel, log)
	if err != nil {
		return errors.Join(err, listener.Close())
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
	var calls, background, last errgroup.Group
	backgroundCtx, stopBackground := context.WithCancel(context.WithoutCancel(ctx))
	defer stopBackground()
	lastCtx, stopLast := context.WithCancel(context.WithoutCancel(ctx))
	defer stopLast()

	start(&last, "admin", func() error { return admin.Run(lastCtx, s.AdminAddr) })
	start(&background, "events", func() error { return consumer.Run(backgroundCtx) })
	start(&calls, "grpc", func() error { return server.Serve(listener) })
	log.InfoContext(ctx, "started", "grpc", s.GRPCAddr)

	<-failed.Done()
	log.InfoContext(ctx, "stopping")
	admin.Drain()
	time.Sleep(times.notice)
	force := time.AfterFunc(times.calls, server.Stop)
	server.GracefulStop()
	force.Stop()
	err = calls.Wait()
	stopBackground()
	err = errors.Join(err, background.Wait())
	stopLast()
	err = errors.Join(err, last.Wait())
	log.InfoContext(ctx, "stopped")
	return err
}
