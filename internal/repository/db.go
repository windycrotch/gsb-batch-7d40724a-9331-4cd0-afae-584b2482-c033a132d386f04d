// Package repository is the data-access layer: plain database/sql
// against SQLite (pure-Go modernc.org/sqlite driver — no CGO, so the
// binary builds and runs anywhere without a C toolchain). No ORM: every
// query is explicit SQL, which keeps them inspectable and means there's
// never a mystery about what actually hits the database.
package repository

import (
	"context"
	"database/sql"
	_ "embed"
	"fmt"

	_ "modernc.org/sqlite"
)

//go:embed migrations/0001_init.sql
var initSchema string

// Open opens (creating if necessary) the SQLite database at path, applies
// the embedded schema idempotently, and tunes pragmas for a server
// workload (WAL so readers don't block on a writer, a busy timeout so
// concurrent writers retry instead of failing immediately with
// SQLITE_BUSY, and foreign key enforcement, which SQLite leaves off by
// default unless explicitly enabled per-connection).
func Open(ctx context.Context, path string) (*sql.DB, error) {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, fmt.Errorf("open sqlite database: %w", err)
	}

	// SQLite has a single writer; a large pool just adds contention.
	db.SetMaxOpenConns(1)

	pragmas := []string{
		"PRAGMA foreign_keys = ON;",
		"PRAGMA journal_mode = WAL;",
		"PRAGMA busy_timeout = 5000;",
	}
	for _, p := range pragmas {
		if _, err := db.ExecContext(ctx, p); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("set pragma %q: %w", p, err)
		}
	}

	if _, err := db.ExecContext(ctx, initSchema); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("apply schema: %w", err)
	}

	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping sqlite database: %w", err)
	}

	return db, nil
}
