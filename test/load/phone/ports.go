//go:build capacity

package phone

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"sync/atomic"
	"time"
)

// UseManyPorts lets the WebSockets of this process take their own local ports.
// Many systems choose from only 16,000 or 28,000, which is too few for one worker
// and one backend on the same computer. Call it before the first connection.
func UseManyPorts() {
	const first, last = 10_000, 48_000
	var next atomic.Int64
	sockets.Transport.(*http.Transport).DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		var err error
		for range 100 { // others use some of these ports
			port := first + int(next.Add(1))%(last-first)
			d := net.Dialer{Timeout: 5 * time.Second, KeepAlive: 60 * time.Second, LocalAddr: &net.TCPAddr{Port: port}}
			var c net.Conn
			if c, err = d.DialContext(ctx, network, address); err == nil || ctx.Err() != nil {
				return c, err
			}
		}
		return nil, fmt.Errorf("no port is free: %w", err)
	}
}
