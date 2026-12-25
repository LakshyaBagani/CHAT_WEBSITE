package connection

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	connectionv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/connection/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/connection/internal/frame"
)

const (
	chatLaneSize  = 64
	lightLaneSize = 32
)

// inFrame is a frame of the app that waits in a lane.
type inFrame struct {
	frame.In
	at time.Time
}

// Conn is one connected device.
type Conn struct {
	id   ConnID
	who  Identity
	out  chan *frame.Out // only the writer reads it
	chat chan *inFrame   // msg.*, log.*, chat.* in order
	// light has everything else, so that a slow Chat does not delay ringing.
	light chan *inFrame

	expiry   atomic.Int64  // of the access token, Unix ms
	reattach chan struct{} // buffer 1: tell Chat again where this device is
	// routed is closed when this connection will not write its route any more,
	// except for a refresh. The next connection of the device waits for it.
	routed chan struct{}

	done  <-chan struct{} // closed when the connection ends
	close context.CancelCauseFunc

	metrics *Metrics

	mu        sync.Mutex
	appOpen   bool
	announced bool // Presence may believe that the app is open
	watching  *commonv1.ChatRef
}

func newConn(who Identity, sendQueue int, done <-chan struct{}, closeConn context.CancelCauseFunc, m *Metrics) *Conn {
	c := &Conn{
		id:       ConnID(uuid.New()),
		who:      who,
		out:      make(chan *frame.Out, sendQueue),
		chat:     make(chan *inFrame, chatLaneSize),
		light:    make(chan *inFrame, lightLaneSize),
		reattach: make(chan struct{}, 1),
		routed:   make(chan struct{}),
		done:     done,
		close:    closeConn,
		metrics:  m,
	}
	c.expiry.Store(who.Expires.UnixMilli())
	return c
}

func (c *Conn) route(server string) Route {
	return Route{User: c.who.User, Device: c.who.Device, Server: server, Conn: c.id, Kind: c.who.Kind}
}

func (c *Conn) ended() bool {
	select {
	case <-c.done:
		return true
	default:
		return false
	}
}

// isRouted reports whether the connection has tried to write its route.
func (c *Conn) isRouted() bool {
	select {
	case <-c.routed:
		return true
	default:
		return false
	}
}

// send puts frames into the queue without waiting. If the app reads so slowly
// that the queue is full, presence and typing are dropped. Anything else ends
// the connection, and Chat sends the rest after the reconnect.
func (c *Conn) send(frames ...frame.Out) connectionv1.PushResult {
	for i := range frames {
		if c.ended() {
			return connectionv1.PushResult_PUSH_RESULT_NOT_CONNECTED
		}
		select {
		case c.out <- &frames[i]:
		default:
			c.metrics.queueFull.WithLabelValues("out").Inc()
			if !frames[i].Disposable() {
				c.close(errTooSlow)
			}
			return connectionv1.PushResult_PUSH_RESULT_SLOW
		}
	}
	return connectionv1.PushResult_PUSH_RESULT_QUEUED
}

// askAttach makes the chat lane attach the device again. It never waits.
func (c *Conn) askAttach() {
	select {
	case c.reattach <- struct{}{}:
	default: // asked already
	}
}

func (c *Conn) setAppOpen(open bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.appOpen = open
	if open {
		c.announced = true
	}
}

// closeAnnounced notes that Presence knows that the app is closed.
func (c *Conn) closeAnnounced() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.announced = false
}

func (c *Conn) setWatching(chat *commonv1.ChatRef) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.watching = chat
}

// presence returns what Presence should know. The chat must not be changed.
func (c *Conn) presence() (open, announced bool, watching *commonv1.ChatRef) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.appOpen, c.announced, c.watching
}

// writeLoop is the only writer of frames and pings.
func (c *Conn) writeLoop(ctx context.Context, sock Socket, cfg Config) error {
	ping := time.NewTicker(cfg.PingEvery)
	defer ping.Stop()
	// A call in progress is ended by Socket.Close and not by ctx, because
	// breaking off a write would keep the close code from the app.
	calls := context.WithoutCancel(ctx)
	for {
		select {
		case <-ctx.Done():
			return nil
		default:
		}
		select {
		case <-ctx.Done():
			return nil
		case f := <-c.out:
			err := sock.Write(calls, f.Body, cfg.WriteTimeout)
			if errors.Is(err, ErrWriteTimeout) {
				return errTooSlow
			}
			if err != nil {
				return err
			}
			c.metrics.frames.WithLabelValues("out", string(f.Type)).Inc()
		case <-ping.C:
			err := sock.Ping(calls, cfg.PongWait)
			if errors.Is(err, ErrPongTimeout) {
				return errNoSignal
			}
			if err != nil {
				return err
			}
		}
	}
}
