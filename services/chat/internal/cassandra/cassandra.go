// Package cassandra reads and writes the tables of the Chat service. See
// docs/contracts/storage.md, section 1.
package cassandra

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"strconv"
	"strings"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/metrics"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/migrations"
)

const (
	readTry    = 500 * time.Millisecond
	readTries  = 2
	writeLimit = time.Second
)

// Dependency measures one call; see telemetry.Telemetry.
type Dependency func(ctx context.Context, dependency, operation string) (done func(error))

// Store is the connection to one keyspace.
type Store struct {
	// Hidden makes the store read and delete rows of kind 'hid' too. Set it before
	// the first call. Without it, each query is what it was before they existed.
	Hidden bool
	// GroupProgress makes it read and delete the rows of group_progress too, in the
	// same way.
	GroupProgress bool

	session *gocql.Session
	measure Dependency
	metrics *metrics.Metrics
	slots   chan struct{} // one for each call that can run at the same time
	now     func() time.Time
}

// Open connects. It fails if no server answers. At most maxCalls calls run at
// the same time.
func Open(hosts []string, keyspace string, maxCalls int, measure Dependency, m *metrics.Metrics) (*Store, error) {
	session, err := connect(hosts, keyspace, 5*time.Second)
	if err != nil {
		return nil, err
	}
	return newStore(session, maxCalls, measure, m), nil
}

func newStore(session *gocql.Session, maxCalls int, measure Dependency, m *metrics.Metrics) *Store {
	m.CassandraLimit.Set(float64(maxCalls))
	return &Store{session: session, measure: measure, metrics: m, slots: make(chan struct{}, maxCalls), now: time.Now}
}

func connect(hosts []string, keyspace string, timeout time.Duration) (*gocql.Session, error) {
	c := gocql.NewCluster(hosts...)
	c.Keyspace = keyspace
	c.Consistency = gocql.LocalQuorum
	c.SerialConsistency = gocql.LocalSerial
	c.Timeout = timeout // the calls have shorter limits of their own
	c.ConnectTimeout = 5 * time.Second
	c.NumConns = 4
	c.PageSize = 200
	// Never repeated by the driver: a batch whose result is unknown must not run
	// a second time.
	c.RetryPolicy = nil
	c.DefaultIdempotence = false
	c.Logger = gocql.NewLogger(gocql.LogLevelNone) // each call reports its own error
	if len(hosts) == 1 {
		// One node, perhaps behind a mapped port: reach it at the configured
		// address, not at the one that it has inside its network. Do not use
		// DisableInitialHostLookup for this: with it, the driver can lose its
		// connections for good when the node comes back.
		if host, port, err := net.SplitHostPort(hosts[0]); err == nil {
			c.Hosts = []string{host}
			if c.Port, err = strconv.Atoi(port); err != nil {
				return nil, fmt.Errorf("cassandra: port of %s: %w", hosts[0], err)
			}
			c.AddressTranslator = gocql.AddressTranslatorFunc(func(addr net.IP, port int) (net.IP, int) {
				found, err := net.LookupIP(host) // it can have a new address after a restart
				if err != nil || len(found) == 0 {
					return addr, port
				}
				for _, ip := range found {
					if ip.To4() != nil {
						return ip, c.Port
					}
				}
				return found[0], c.Port
			})
		}
	} else {
		c.PoolConfig.HostSelectionPolicy = gocql.TokenAwareHostPolicy(gocql.RoundRobinHostPolicy())
	}
	session, err := c.CreateSession()
	if err != nil {
		return nil, fmt.Errorf("cassandra: connect: %w", err)
	}
	return session, nil
}

// Close closes the connections.
func (s *Store) Close() { s.session.Close() }

// Ping checks that a node answers.
func (s *Store) Ping(ctx context.Context) error {
	return s.read(ctx, "ping", func(ctx context.Context) error {
		return s.session.Query(`SELECT release_version FROM system.local`).Consistency(gocql.One).ExecContext(ctx)
	})
}

// Migrate creates the tables. It can be repeated.
func Migrate(ctx context.Context, hosts []string, keyspace string) error {
	session, err := connect(hosts, keyspace, time.Minute)
	if err != nil {
		return err
	}
	defer session.Close()
	names, err := fs.Glob(migrations.Files, "*.cql") // sorted
	if err != nil {
		return fmt.Errorf("cassandra: list migrations: %w", err)
	}
	for _, name := range names {
		script, err := migrations.Files.ReadFile(name)
		if err != nil {
			return fmt.Errorf("cassandra: read migration: %w", err)
		}
		for statement := range strings.SplitSeq(string(script), ";\n") {
			if statement = withoutComments(statement); statement == "" {
				continue
			}
			if err := session.Query(statement).ExecContext(ctx); err != nil {
				return fmt.Errorf("cassandra: %s: %w", name, err)
			}
		}
	}
	if err := session.AwaitSchemaAgreement(ctx); err != nil {
		return fmt.Errorf("cassandra: schema agreement: %w", err)
	}
	return nil
}

func withoutComments(statement string) string {
	var kept []string
	for line := range strings.Lines(statement) {
		if !strings.HasPrefix(strings.TrimSpace(line), "--") {
			kept = append(kept, line)
		}
	}
	return strings.TrimSpace(strings.Join(kept, ""))
}

// acquire waits for one of the slots for calls to Cassandra. measure does not
// see this time, nor the calls that give up: Cassandra is not the reason.
func (s *Store) acquire(ctx context.Context) error {
	start := time.Now()
	select {
	case s.slots <- struct{}{}:
		s.metrics.CassandraWait.WithLabelValues(metrics.SlotFree).Observe(time.Since(start).Seconds())
		s.metrics.CassandraCalls.Inc()
		return nil
	case <-ctx.Done():
		s.metrics.CassandraWait.WithLabelValues(metrics.SlotNone).Observe(time.Since(start).Seconds())
		return fmt.Errorf("cassandra: too many calls: %w", ctx.Err())
	}
}

func (s *Store) release() {
	s.metrics.CassandraCalls.Dec()
	<-s.slots
}

// read runs a query that changes nothing, or nothing more when it is repeated,
// up to two times.
func (s *Store) read(ctx context.Context, operation string, query func(context.Context) error) error {
	var err error
	for range readTries {
		if err = s.once(ctx, operation, readTry, query); err == nil || errors.Is(err, errBadRow) || ctx.Err() != nil {
			break
		}
	}
	if err != nil {
		return fmt.Errorf("cassandra: %s: %w", operation, err)
	}
	return nil
}

// once runs a query one time. The limit is also for the wait for a slot.
func (s *Store) once(ctx context.Context, operation string, within time.Duration, query func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, within)
	defer cancel()
	if err := s.acquire(ctx); err != nil {
		return err
	}
	defer s.release()
	done := s.measure(ctx, "cassandra", operation)
	err := query(ctx)
	done(err)
	return err
}
