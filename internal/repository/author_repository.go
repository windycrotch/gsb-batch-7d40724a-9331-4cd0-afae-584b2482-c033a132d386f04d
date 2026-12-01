package repository

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"Library-Management-Backend/internal/models"
)

type AuthorRepository struct{ db Querier }

func NewAuthorRepository(db Querier) *AuthorRepository { return &AuthorRepository{db: db} }

var ErrNotFound = errors.New("not found")

func (r *AuthorRepository) Create(ctx context.Context, a *models.Author) error {
	now := time.Now().UTC()
	res, err := r.db.ExecContext(ctx,
		`INSERT INTO authors (name, bio, created_at, updated_at) VALUES (?, ?, ?, ?)`,
		a.Name, a.Bio, now, now,
	)
	if err != nil {
		return fmt.Errorf("insert author: %w", err)
	}
	id, err := res.LastInsertId()
	if err != nil {
		return fmt.Errorf("read inserted author id: %w", err)
	}
	a.ID, a.CreatedAt, a.UpdatedAt = id, now, now
	return nil
}

func (r *AuthorRepository) GetByID(ctx context.Context, id int64) (*models.Author, error) {
	var a models.Author
	err := r.db.QueryRowContext(ctx,
		`SELECT id, name, bio, created_at, updated_at FROM authors WHERE id = ?`, id,
	).Scan(&a.ID, &a.Name, &a.Bio, &a.CreatedAt, &a.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get author %d: %w", id, err)
	}
	return &a, nil
}

func (r *AuthorRepository) List(ctx context.Context, limit, offset int) ([]models.Author, int, error) {
	total, err := r.count(ctx)
	if err != nil {
		return nil, 0, err
	}

	rows, err := r.db.QueryContext(ctx,
		`SELECT id, name, bio, created_at, updated_at FROM authors ORDER BY id LIMIT ? OFFSET ?`,
		limit, offset,
	)
	if err != nil {
		return nil, 0, fmt.Errorf("list authors: %w", err)
	}
	defer func() { _ = rows.Close() }()

	authors := make([]models.Author, 0, limit)
	for rows.Next() {
		var a models.Author
		if err := rows.Scan(&a.ID, &a.Name, &a.Bio, &a.CreatedAt, &a.UpdatedAt); err != nil {
			return nil, 0, fmt.Errorf("scan author: %w", err)
		}
		authors = append(authors, a)
	}
	return authors, total, rows.Err()
}

func (r *AuthorRepository) count(ctx context.Context) (int, error) {
	var total int
	if err := r.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM authors`).Scan(&total); err != nil {
		return 0, fmt.Errorf("count authors: %w", err)
	}
	return total, nil
}

func (r *AuthorRepository) Update(ctx context.Context, a *models.Author) error {
	now := time.Now().UTC()
	res, err := r.db.ExecContext(ctx,
		`UPDATE authors SET name = ?, bio = ?, updated_at = ? WHERE id = ?`,
		a.Name, a.Bio, now, a.ID,
	)
	if err != nil {
		return fmt.Errorf("update author %d: %w", a.ID, err)
	}
	if err := requireRowAffected(res); err != nil {
		return err
	}
	a.UpdatedAt = now
	return nil
}

func (r *AuthorRepository) Delete(ctx context.Context, id int64) error {
	res, err := r.db.ExecContext(ctx, `DELETE FROM authors WHERE id = ?`, id)
	if err != nil {
		return fmt.Errorf("delete author %d: %w", id, err)
	}
	return requireRowAffected(res)
}

// requireRowAffected turns a successful-but-no-op UPDATE/DELETE (target
// row didn't exist) into ErrNotFound, so callers get the same error
// whether the row never existed or was deleted a moment earlier — the
// underlying driver reports both as "0 rows affected, no error".
func requireRowAffected(res sql.Result) error {
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("read rows affected: %w", err)
	}
	if n == 0 {
		return ErrNotFound
	}
	return nil
}
