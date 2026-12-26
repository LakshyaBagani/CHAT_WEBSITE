// Package postgres reads and writes group_db. It has queries only; the rules are
// in the packages that call it.
//
// Every change to a group happens in one transaction that first locks its row in
// groups. So changes to one group happen one after the other, and its events
// keep their order.
package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/pressly/goose/v3/lock"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/group/internal/breaker"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/group/internal/group"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/group/migrations"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
)

const (
	timeLimit = 2 * time.Second // of one transaction
	maxConns  = 20
	maxTries  = 3 // only when PostgreSQL asks to run a transaction again
)

// DB is a pool of connections to group_db.
type DB struct {
	pool      *pgxpool.Pool
	telemetry *telemetry.Telemetry
	breaker   *breaker.Breaker
	onEvents  func()
}

// Open connects when the first query runs, so it also succeeds while
// PostgreSQL is down. onEvents is called after each commit that wrote events;
// it must not block.
func Open(dsn string, t *telemetry.Telemetry, onEvents func()) (*DB, error) {
	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, errors.New("postgres: the DSN is not valid") // err can contain the password
	}
	config.MaxConns = maxConns
	// The server also stops what a lost client left behind.
	config.ConnConfig.RuntimeParams["statement_timeout"] = "2000"
	config.ConnConfig.RuntimeParams["idle_in_transaction_session_timeout"] = "5000"
	pool, err := pgxpool.NewWithConfig(context.Background(), config)
	if err != nil {
		return nil, fmt.Errorf("postgres: %w", err)
	}
	return &DB{
		pool:      pool,
		telemetry: t,
		breaker:   breaker.New("postgres", isFailure, t.SetBreaker),
		onEvents:  onEvents,
	}, nil
}

// Close waits until all connections are returned.
func (db *DB) Close() { db.pool.Close() }

// Ping asks PostgreSQL for an answer.
func (db *DB) Ping(ctx context.Context) error {
	if err := db.pool.Ping(ctx); err != nil {
		return errors.New("postgres does not answer") // shown on /readyz
	}
	return nil
}

// Migrate brings the tables to the newest version. Several servers can call it
// at once.
func Migrate(ctx context.Context, dsn string) error {
	config, err := pgx.ParseConfig(dsn)
	if err != nil {
		return errors.New("postgres: the DSN is not valid")
	}
	conn := stdlib.OpenDB(*config)
	defer func(c *sql.DB) { _ = c.Close() }(conn) // nothing is left to save
	locker, err := lock.NewPostgresSessionLocker()
	if err != nil {
		return fmt.Errorf("migration lock: %w", err)
	}
	provider, err := goose.NewProvider(goose.DialectPostgres, conn, migrations.Files, goose.WithSessionLocker(locker))
	if err != nil {
		return fmt.Errorf("migrations: %w", err)
	}
	if _, err := provider.Up(ctx); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}
	return nil
}

// inTx runs fn in one transaction and saves it if fn returns nil. fn can run more
// than once, so it must not change anything outside, except variables that it
// sets each time. operation names it in the metrics.
func (db *DB) inTx(ctx context.Context, operation string, o pgx.TxOptions, fn func(context.Context, pgx.Tx) error) error {
	var err error
	for try := range maxTries {
		if try > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Duration(10+rand.IntN(40)) * time.Millisecond):
			}
		}
		err = db.call(ctx, operation, func(ctx context.Context) error {
			return pgx.BeginTxFunc(ctx, db.pool, o, func(tx pgx.Tx) error { return fn(ctx, tx) })
		})
		if !mustRunAgain(err) {
			return err
		}
	}
	return err
}

// call limits and measures one use of PostgreSQL.
func (db *DB) call(ctx context.Context, operation string, fn func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, timeLimit)
	defer cancel()
	done := db.telemetry.Dependency(ctx, "postgres", operation)
	err := db.breaker.Do(func() error { return fn(ctx) })
	if isAnswer(err) {
		done(nil)
		return err
	}
	done(err)
	return fmt.Errorf("postgres: %s: %w", operation, err)
}

// isAnswer reports whether err is a result and not a problem.
func isAnswer(err error) bool {
	var refusal *group.Refusal
	return err == nil || errors.As(err, &refusal)
}

// isFailure reports whether err says that PostgreSQL is in trouble.
func isFailure(err error) bool {
	if isAnswer(err) {
		return false
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && len(pgErr.Code) == 5 {
		switch pgErr.Code[:2] {
		case "08", "53", "57", "58", "XX": // connection, resources, shutdown, system, internal
			return true
		}
		return false
	}
	return true
}

func mustRunAgain(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && (pgErr.Code == "40001" || pgErr.Code == "40P01")
}

// notFound turns "no rows" into group.ErrNotFound.
func notFound(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return group.ErrNotFound
	}
	return err
}

// Lock names a job that only one server may do at a time.
type Lock int64

// The numbers are shared by all versions of the service that run at once.
const (
	LockOutbox Lock = 7001 + iota
	LockAclRepair
	LockAclCompare
	LockAccounts
)

// Conn is the connection that holds a Lock. If it breaks, the lock is gone and
// its queries fail.
type Conn struct{ conn *pgxpool.Conn }

// WithLock runs fn while this server holds the lock. held is false if another
// server has it; fn did not run then.
func (db *DB) WithLock(ctx context.Context, l Lock, fn func(context.Context, *Conn) error) (held bool, err error) {
	acquire, cancel := context.WithTimeout(ctx, timeLimit)
	defer cancel()
	conn, err := db.pool.Acquire(acquire)
	if err != nil {
		return false, fmt.Errorf("postgres: lock %d: %w", l, err)
	}
	defer conn.Release()
	if err := conn.QueryRow(acquire, `SELECT pg_try_advisory_lock($1)`, int64(l)).Scan(&held); err != nil {
		closeNow(conn) // the lock may have been given
		return false, fmt.Errorf("postgres: lock %d: %w", l, err)
	}
	if !held {
		return false, nil
	}
	defer func() {
		release, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeLimit)
		defer cancel()
		if _, unlockErr := conn.Exec(release, `SELECT pg_advisory_unlock($1)`, int64(l)); unlockErr != nil {
			closeNow(conn) // the lock ends with the connection
		}
	}()
	return true, fn(ctx, &Conn{conn})
}

func closeNow(conn *pgxpool.Conn) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = conn.Conn().Close(ctx) // the pool drops a closed connection
}
