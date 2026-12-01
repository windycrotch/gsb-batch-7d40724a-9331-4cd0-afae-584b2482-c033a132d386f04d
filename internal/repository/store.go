package repository

import (
	"context"
	"database/sql"
	"fmt"
)

// Querier is satisfied by both *sql.DB and *sql.Tx, so every repository
// below can run either against the pool directly or inside a caller's
// transaction without any code duplication.
type Querier interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// Store bundles every repository and is the one dependency handlers/
// services take. WithinTx hands the callback a Store whose repositories
// all share a single transaction — used by the loan service so
// "decrement available_copies" and "insert the loan row" can never
// happen one without the other.
type Store struct {
	db *sql.DB

	Authors     *AuthorRepository
	Books       *BookRepository
	Borrowers   *BorrowerRepository
	Loans       *LoanRepository
	Idempotency *IdempotencyRepository
}

func NewStore(db *sql.DB) *Store {
	return newStoreFrom(db, db)
}

func newStoreFrom(db *sql.DB, q Querier) *Store {
	return &Store{
		db:          db,
		Authors:     NewAuthorRepository(q),
		Books:       NewBookRepository(q),
		Borrowers:   NewBorrowerRepository(q),
		Loans:       NewLoanRepository(q),
		Idempotency: NewIdempotencyRepository(q),
	}
}

// WithinTx runs fn against a Store bound to a single transaction,
// committing on success and rolling back if fn returns an error or panics.
func (s *Store) WithinTx(ctx context.Context, fn func(*Store) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}

	txStore := newStoreFrom(s.db, tx)

	defer func() {
		if p := recover(); p != nil {
			_ = tx.Rollback()
			panic(p)
		}
	}()

	if err := fn(txStore); err != nil {
		if rbErr := tx.Rollback(); rbErr != nil {
			return fmt.Errorf("%w (rollback also failed: %v)", err, rbErr)
		}
		return err
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit transaction: %w", err)
	}
	return nil
}
