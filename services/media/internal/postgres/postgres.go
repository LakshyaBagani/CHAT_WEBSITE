// Package postgres reads and writes media_db. It has queries only; the rules are
// in the packages that call it.
//
// A change that depends on what is stored happens in one transaction that first
// locks what it needs, always in this order: message, file; or: transfer. So
// two changes can never wait for each other. What was read before the lock is
// read again after it.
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

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/guard"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/media"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/migrations"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
)

const (
	timeLimit = 2 * time.Second // of one transaction
	maxConns  = 20
	maxTries  = 3 // only when PostgreSQL asks to run a transaction again
	maxCalls  = 256
)

// once: a transaction is repeated only by InTx.
var once = guard.Limits{Try: timeLimit, Total: timeLimit, Tries: 1}

// ErrNotFound means that no row matched.
var ErrNotFound = errors.New("not found")

// DB is a pool of connections to media_db.
type DB struct {
	pool      *pgxpool.Pool
	telemetry *telemetry.Telemetry
	guard     *guard.Guard
	onEvent   func()
}

// Open connects when the first query runs, so it also succeeds while
// PostgreSQL is down. onEvent is called after each commit that wrote an event; it
// must not block.
func Open(dsn string, t *telemetry.Telemetry, onEvent func()) (*DB, error) {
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
		guard:     guard.New("postgres", maxCalls, isFailure, t.SetBreaker),
		onEvent:   onEvent,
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

// Tx is one running transaction.
type Tx struct {
	tx        pgx.Tx
	telemetry *telemetry.Telemetry
	wrote     bool // an event
}

// InTx runs fn in one transaction and saves it if fn returns nil.
// fn can run more than once, so it must not change anything outside, except
// variables that it sets each time. operation names it in the metrics.
func (db *DB) InTx(ctx context.Context, operation string, fn func(context.Context, *Tx) error) error {
	var err error
	for try := range maxTries {
		if try > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Duration(10+rand.IntN(40)) * time.Millisecond):
			}
		}
		if err = db.tryTx(ctx, operation, fn); !mustRunAgain(err) {
			return err
		}
	}
	return err
}

func (db *DB) tryTx(ctx context.Context, operation string, fn func(context.Context, *Tx) error) error {
	wrote := false
	err := db.call(ctx, operation, func(ctx context.Context) error {
		return pgx.BeginFunc(ctx, db.pool, func(pgxTx pgx.Tx) error {
			tx := &Tx{tx: pgxTx, telemetry: db.telemetry}
			err := fn(ctx, tx)
			wrote = tx.wrote
			return err
		})
	})
	if err == nil && wrote {
		db.onEvent()
	}
	return err
}

// call limits and measures one use of PostgreSQL.
func (db *DB) call(ctx context.Context, operation string, fn func(context.Context) error) error {
	done := db.telemetry.Dependency(ctx, "postgres", operation)
	err := db.guard.Do(ctx, once, fn)
	if isAnswer(err) {
		done(nil)
		return err
	}
	done(err)
	return fmt.Errorf("postgres: %s: %w", operation, err)
}

// isAnswer reports whether err is a result and not a problem.
func isAnswer(err error) bool {
	var refusal *media.Refusal
	return err == nil || errors.As(err, &refusal) || errors.Is(err, ErrNotFound)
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

// notFound turns "no rows" into ErrNotFound.
func notFound(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	return err
}

// Lock names a job that only one server may do at a time.
type Lock int64

// The numbers are shared by all versions of the service that run at once.
const (
	LockOutbox Lock = 7201 + iota
	LockDeleteFiles
	LockTransfers
	LockCleanup
	LockRemoved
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
