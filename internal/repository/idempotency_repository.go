package repository

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

// IdempotencyRepository persists the ledger of borrow/return requests that
// carried a client-supplied request identifier. The (operation, key) pair
// is the primary key, so the database itself guarantees at most one
// request can claim a given identifier: a duplicate INSERT fails with a
// UNIQUE violation instead of letting a second request apply the same
// accounting change again.
type IdempotencyRepository struct{ db Querier }

func NewIdempotencyRepository(db Querier) *IdempotencyRepository {
	return &IdempotencyRepository{db: db}
}

// IdempotencyOutcome is the recorded result of a claimed request.
// "pending" only ever exists inside an open transaction (the claim and the
// outcome are written in the same Store.WithinTx), so it is never visible
// to a reader in a committed database.
type IdempotencyOutcome string

const (
	IdempotencyPending IdempotencyOutcome = "pending"
	IdempotencySuccess IdempotencyOutcome = "success"
	IdempotencyFailure IdempotencyOutcome = "failure"
)

// IdempotencyRecord is one row of the ledger: either a successful result
// (LoanID points at the created/returned loan) or a recorded business
// failure (ErrorCode/ErrorMessage describe exactly what the first request
// got back, so a retry can be answered identically).
type IdempotencyRecord struct {
	Operation    string
	Key          string
	Fingerprint  string
	Outcome      IdempotencyOutcome
	LoanID       *int64
	ErrorCode    string
	ErrorMessage string
}

// Claim atomically reserves (operation, key) for the caller inside its
// transaction. A UNIQUE violation means some other request already owns
// the identifier; the caller must then roll back and replay that
// request's recorded result rather than doing the work a second time.
func (r *IdempotencyRepository) Claim(ctx context.Context, operation, key, fingerprint string) error {
	_, err := r.db.ExecContext(ctx,
		`INSERT INTO idempotency_keys (operation, key, fingerprint, outcome) VALUES (?, ?, ?, ?)`,
		operation, key, fingerprint, string(IdempotencyPending),
	)
	if err != nil {
		if IsUniqueViolation(err) {
			return ErrDuplicateIdempotencyKey
		}
		return fmt.Errorf("claim idempotency key %q/%q: %w", operation, key, err)
	}
	return nil
}

// Complete fills in the outcome of a claimed request. It must be called in
// the same transaction as Claim, so a request either commits both its
// accounting change and its ledger row, or neither.
func (r *IdempotencyRepository) Complete(ctx context.Context, operation, key string, outcome IdempotencyOutcome, loanID *int64, errorCode, errorMessage string) error {
	var loanArg any
	if loanID != nil {
		loanArg = *loanID
	}
	res, err := r.db.ExecContext(ctx,
		`UPDATE idempotency_keys SET outcome = ?, loan_id = ?, error_code = ?, error_message = ?
		 WHERE operation = ? AND key = ? AND outcome = ?`,
		string(outcome), loanArg, errorCode, errorMessage,
		operation, key, string(IdempotencyPending),
	)
	if err != nil {
		return fmt.Errorf("complete idempotency key %q/%q: %w", operation, key, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("read rows affected: %w", err)
	}
	if n == 0 {
		// The claim vanished — only possible if the caller's transaction
		// was itself rolled back, which is a programming error, not a
		// legitimate client condition.
		return fmt.Errorf("idempotency claim %q/%q not found in transaction", operation, key)
	}
	return nil
}

// Get returns the committed ledger record for (operation, key), or
// ErrNotFound when no request with that identifier has completed yet.
func (r *IdempotencyRepository) Get(ctx context.Context, operation, key string) (*IdempotencyRecord, error) {
	var (
		rec    IdempotencyRecord
		loanID sql.NullInt64
		errorCode,
		errorMessage sql.NullString
		outcome string
	)
	err := r.db.QueryRowContext(ctx,
		`SELECT operation, key, fingerprint, outcome, loan_id, error_code, error_message
		 FROM idempotency_keys WHERE operation = ? AND key = ?`,
		operation, key,
	).Scan(&rec.Operation, &rec.Key, &rec.Fingerprint, &outcome, &loanID, &errorCode, &errorMessage)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get idempotency key %q/%q: %w", operation, key, err)
	}
	rec.Outcome = IdempotencyOutcome(outcome)
	if loanID.Valid {
		id := loanID.Int64
		rec.LoanID = &id
	}
	rec.ErrorCode, rec.ErrorMessage = errorCode.String, errorMessage.String
	return &rec, nil
}

var ErrDuplicateIdempotencyKey = errors.New("idempotency key already claimed")
