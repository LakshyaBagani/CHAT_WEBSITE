// Package postgres reads and writes notification_db. It has queries only; the
// rules are in the packages that call it.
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

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/breaker"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/notification"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/migrations"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
)

const (
	timeLimit = 2 * time.Second // of one transaction
	maxConns  = 20
	maxTries  = 3 // only when PostgreSQL asks to run a transaction again
)

// DB is a pool of connections to notification_db.
type DB struct {
	pool      *pgxpool.Pool
	telemetry *telemetry.Telemetry
	breaker   *breaker.Breaker
}

// Open connects when the first query runs, so it also succeeds while
// PostgreSQL is down.
func Open(dsn string, t *telemetry.Telemetry) (*DB, error) {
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
	if err == nil || errors.Is(err, notification.ErrLoggedOut) { // an answer, not a problem
		done(nil)
		return err
	}
	done(err)
	return fmt.Errorf("postgres: %s: %w", operation, err)
}

// isFailure reports whether err says that PostgreSQL is in trouble.
func isFailure(err error) bool {
	if err == nil || errors.Is(err, notification.ErrLoggedOut) {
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

// mustRunAgain is also true when two devices save the same token at once: the
// second try removes it from the first.
func mustRunAgain(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && (pgErr.Code == "40001" || pgErr.Code == "40P01" || pgErr.Code == "23505")
}

// lockMutes is held by the one server that sends mutes to Chat.
const lockMutes int64 = 7001

// lockUsers is the first of the two numbers of a lock for one user. PostgreSQL
// keeps locks with two numbers apart from those with one.
const lockUsers int32 = 7002

// Alone runs fn while this server holds the lock for sending mutes. If another
// server has it, fn does not run.
func (db *DB) Alone(ctx context.Context, fn func(context.Context) error) error {
	acquire, cancel := context.WithTimeout(ctx, timeLimit)
	defer cancel()
	conn, err := db.pool.Acquire(acquire)
	if err != nil {
		return fmt.Errorf("postgres: lock: %w", err)
	}
	defer conn.Release()
	var held bool
	if err := conn.QueryRow(acquire, `SELECT pg_try_advisory_lock($1)`, lockMutes).Scan(&held); err != nil {
		closeNow(conn) // the lock may have been given
		return fmt.Errorf("postgres: lock: %w", err)
	}
	if !held {
		return nil
	}
	defer func() {
		release, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeLimit)
		defer cancel()
		if _, err := conn.Exec(release, `SELECT pg_advisory_unlock($1)`, lockMutes); err != nil {
			closeNow(conn) // the lock ends with the connection
		}
	}()
	return fn(ctx)
}

func closeNow(conn *pgxpool.Conn) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = conn.Conn().Close(ctx) // the pool drops a closed connection
}
