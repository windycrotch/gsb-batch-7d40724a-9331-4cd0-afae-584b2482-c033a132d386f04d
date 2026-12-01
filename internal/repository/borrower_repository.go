package repository

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"Library-Management-Backend/internal/models"
)

type BorrowerRepository struct{ db Querier }

func NewBorrowerRepository(db Querier) *BorrowerRepository { return &BorrowerRepository{db: db} }

var ErrDuplicateEmail = errors.New("a borrower with this email already exists")

func (r *BorrowerRepository) Create(ctx context.Context, b *models.Borrower) error {
	now := time.Now().UTC()
	if b.MembershipDate.IsZero() {
		b.MembershipDate = now
	}
	res, err := r.db.ExecContext(ctx,
		`INSERT INTO borrowers (name, email, phone, membership_date, created_at, updated_at)
		 VALUES (?, ?, ?, ?, ?, ?)`,
		b.Name, b.Email, b.Phone, b.MembershipDate, now, now,
	)
	if err != nil {
		if IsUniqueViolation(err) {
			return ErrDuplicateEmail
		}
		return fmt.Errorf("insert borrower: %w", err)
	}
	id, err := res.LastInsertId()
	if err != nil {
		return fmt.Errorf("read inserted borrower id: %w", err)
	}
	b.ID, b.CreatedAt, b.UpdatedAt = id, now, now
	return nil
}

func (r *BorrowerRepository) GetByID(ctx context.Context, id int64) (*models.Borrower, error) {
	var b models.Borrower
	err := r.db.QueryRowContext(ctx,
		`SELECT id, name, email, phone, membership_date, created_at, updated_at FROM borrowers WHERE id = ?`, id,
	).Scan(&b.ID, &b.Name, &b.Email, &b.Phone, &b.MembershipDate, &b.CreatedAt, &b.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get borrower %d: %w", id, err)
	}
	return &b, nil
}

func (r *BorrowerRepository) List(ctx context.Context, limit, offset int) ([]models.Borrower, int, error) {
	var total int
	if err := r.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM borrowers`).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count borrowers: %w", err)
	}

	rows, err := r.db.QueryContext(ctx,
		`SELECT id, name, email, phone, membership_date, created_at, updated_at FROM borrowers ORDER BY id LIMIT ? OFFSET ?`,
		limit, offset,
	)
	if err != nil {
		return nil, 0, fmt.Errorf("list borrowers: %w", err)
	}
	defer func() { _ = rows.Close() }()

	borrowers := make([]models.Borrower, 0, limit)
	for rows.Next() {
		var b models.Borrower
		if err := rows.Scan(&b.ID, &b.Name, &b.Email, &b.Phone, &b.MembershipDate, &b.CreatedAt, &b.UpdatedAt); err != nil {
			return nil, 0, fmt.Errorf("scan borrower: %w", err)
		}
		borrowers = append(borrowers, b)
	}
	return borrowers, total, rows.Err()
}

func (r *BorrowerRepository) Update(ctx context.Context, b *models.Borrower) error {
	now := time.Now().UTC()
	res, err := r.db.ExecContext(ctx,
		`UPDATE borrowers SET name = ?, email = ?, phone = ?, updated_at = ? WHERE id = ?`,
		b.Name, b.Email, b.Phone, now, b.ID,
	)
	if err != nil {
		if IsUniqueViolation(err) {
			return ErrDuplicateEmail
		}
		return fmt.Errorf("update borrower %d: %w", b.ID, err)
	}
	if err := requireRowAffected(res); err != nil {
		return err
	}
	b.UpdatedAt = now
	return nil
}

func (r *BorrowerRepository) Delete(ctx context.Context, id int64) error {
	res, err := r.db.ExecContext(ctx, `DELETE FROM borrowers WHERE id = ?`, id)
	if err != nil {
		return fmt.Errorf("delete borrower %d: %w", id, err)
	}
	return requireRowAffected(res)
}
