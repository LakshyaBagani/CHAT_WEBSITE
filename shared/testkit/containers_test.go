//go:build integration

package testkit

import (
	"bufio"
	"net"
	"net/http"
	"testing"
	"time"
)

// The containers for Kafka and ZooKeeper are tested by the packages that use
// them. These have no client in this module, so the test speaks to them simply.
func TestContainersAnswer(t *testing.T) {
	t.Run("redis", func(t *testing.T) {
		t.Parallel()
		if got := ask(t, Redis(t), "PING\r\n", 5); got != "+PONG" {
			t.Errorf("answer %q", got)
		}
	})
	t.Run("postgres", func(t *testing.T) {
		t.Parallel()
		dsn := Postgres(t)
		addr := dsn[len("postgres://postgres:test@") : len(dsn)-len("/test?sslmode=disable")]
		// SSLRequest; "N" means that the server speaks the protocol, without TLS.
		if got := ask(t, addr, "\x00\x00\x00\x08\x04\xd2\x16\x2f", 1); got != "N" {
			t.Errorf("answer %q", got)
		}
	})
	t.Run("bookkeeper", func(t *testing.T) {
		t.Parallel()
		b := BookKeeperNodes(t, 1)
		// HTTP/2 in clear text, as gRPC speaks it: the server answers with its settings.
		if got := ask(t, b.Bridges[0].Addr, "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\x00\x00\x00\x04\x00\x00\x00\x00\x00", 4); got[3] != 4 {
			t.Errorf("answer %q", got)
		}
		if len(b.Bookies) != 4 {
			t.Errorf("%d bookies", len(b.Bookies))
		}
	})
	t.Run("object storage", func(t *testing.T) {
		t.Parallel()
		resp, err := http.Get("http://" + ObjectStorage(t).Endpoint + "/media")
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusForbidden { // no signature
			t.Errorf("status %d, want 403", resp.StatusCode)
		}
	})
}

func ask(t *testing.T, addr, question string, answer int) string {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Write([]byte(question)); err != nil {
		t.Fatal(err)
	}
	b, err := bufio.NewReader(conn).Peek(answer)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}
