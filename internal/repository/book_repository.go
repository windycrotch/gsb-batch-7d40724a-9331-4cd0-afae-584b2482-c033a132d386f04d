package repository

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"Library-Management-Backend/internal/models"
)

type BookRepository struct{ db Querier }

func NewBookRepository(db Querier) *BookRepository { return &BookRepository{db: db} }

const bookSelectJoined = `
	SELECT b.id, b.isbn, b.title, b.author_id, a.name, b.genre, b.published_year,
	       b.total_copies, b.available_copies, b.created_at, b.updated_at
	FROM books b JOIN authors a ON a.id = b.author_id`

func scanBook(row interface{ Scan(...any) error }) (models.Book, error) {
	var b models.Book
	err := row.Scan(&b.ID, &b.ISBN, &b.Title, &b.AuthorID, &b.AuthorName, &b.Genre,
		&b.PublishedYear, &b.TotalCopies, &b.AvailableCopies, &b.CreatedAt, &b.UpdatedAt)
	return b, err
}

func (r *BookRepository) Create(ctx context.Context, b *models.Book) error {
	now := time.Now().UTC()
	if b.TotalCopies <= 0 {
		b.TotalCopies = 1
	}
	b.AvailableCopies = b.TotalCopies
	res, err := r.db.ExecContext(ctx,
		`INSERT INTO books (isbn, title, author_id, genre, published_year, total_copies, available_copies, created_at, updated_at)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		b.ISBN, b.Title, b.AuthorID, b.Genre, b.PublishedYear, b.TotalCopies, b.AvailableCopies, now, now,
	)
	if err != nil {
		if IsForeignKeyViolation(err) {
			return fmt.Errorf("author %d: %w", b.AuthorID, ErrNotFound)
		}
		if IsUniqueViolation(err) {
			return ErrDuplicateISBN
		}
		return fmt.Errorf("insert book: %w", err)
	}
	id, err := res.LastInsertId()
	if err != nil {
		return fmt.Errorf("read inserted book id: %w", err)
	}
	b.ID, b.CreatedAt, b.UpdatedAt = id, now, now
	return nil
}

func (r *BookRepository) GetByID(ctx context.Context, id int64) (*models.Book, error) {
	b, err := scanBook(r.db.QueryRowContext(ctx, bookSelectJoined+` WHERE b.id = ?`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get book %d: %w", id, err)
	}
	return &b, nil
}

// BookFilter narrows List results. Zero values mean "no filter" for that field.
type BookFilter struct {
	AuthorID      int64
	Genre         string
	AvailableOnly bool
}

func (r *BookRepository) List(ctx context.Context, filter BookFilter, limit, offset int) ([]models.Book, int, error) {
	where := []string{"1 = 1"}
	args := []any{}

	if filter.AuthorID != 0 {
		where = append(where, "b.author_id = ?")
		args = append(args, filter.AuthorID)
	}
	if filter.Genre != "" {
		where = append(where, "b.genre = ?")
		args = append(args, filter.Genre)
	}
	if filter.AvailableOnly {
		where = append(where, "b.available_copies > 0")
	}
	whereClause := strings.Join(where, " AND ")

	var total int
	countQuery := `SELECT COUNT(*) FROM books b WHERE ` + whereClause
	if err := r.db.QueryRowContext(ctx, countQuery, args...).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count books: %w", err)
	}

	query := bookSelectJoined + ` WHERE ` + whereClause + ` ORDER BY b.id LIMIT ? OFFSET ?`
	rows, err := r.db.QueryContext(ctx, query, append(args, limit, offset)...)
	if err != nil {
		return nil, 0, fmt.Errorf("list books: %w", err)
	}
	defer func() { _ = rows.Close() }()

	books := make([]models.Book, 0, limit)
	for rows.Next() {
		b, err := scanBook(rows)
		if err != nil {
			return nil, 0, fmt.Errorf("scan book: %w", err)
		}
		books = append(books, b)
	}
	return books, total, rows.Err()
}

func (r *BookRepository) Update(ctx context.Context, b *models.Book) error {
	now := time.Now().UTC()
	// available_copies tracks total_copies minus outstanding loans, so
	// changing the shelf size must move availability by the same delta —
	// otherwise an edit could silently break the accounting invariant
	// (or, growing the shelf, leave copies nobody can ever borrow).
	// Doing it in this one statement keeps the read of the old total and
	// the write of the new both atomic. The schema's CHECK constraints
	// reject a reduction below the number of copies currently on loan.
	res, err := r.db.ExecContext(ctx,
		`UPDATE books SET isbn = ?, title = ?, author_id = ?, genre = ?, published_year = ?,
		                 available_copies = available_copies + (? - total_copies),
		                 total_copies = ?, updated_at = ?
		 WHERE id = ?`,
		b.ISBN, b.Title, b.AuthorID, b.Genre, b.PublishedYear,
		b.TotalCopies, b.TotalCopies, now, b.ID,
	)
	if err != nil {
		if IsForeignKeyViolation(err) {
			return fmt.Errorf("author %d: %w", b.AuthorID, ErrNotFound)
		}
		if IsUniqueViolation(err) {
			return ErrDuplicateISBN
		}
		if IsCheckViolation(err) {
			return ErrCopiesBelowOnLoan
		}
		return fmt.Errorf("update book %d: %w", b.ID, err)
	}
	if err := requireRowAffected(res); err != nil {
		return err
	}
	b.UpdatedAt = now
	return nil
}

func (r *BookRepository) Delete(ctx context.Context, id int64) error {
	res, err := r.db.ExecContext(ctx, `DELETE FROM books WHERE id = ?`, id)
	if err != nil {
		return fmt.Errorf("delete book %d: %w", id, err)
	}
	return requireRowAffected(res)
}

// DecrementAvailable claims one copy for a new loan. The WHERE clause
// requires available_copies > 0 so this is safe under concurrent
// borrows: if two requests race, only one UPDATE affects a row — the
// loser gets 0 rows affected (ErrNoCopiesAvailable), never a negative
// count. Always call this inside a Store.WithinTx alongside inserting
// the Loan row.
func (r *BookRepository) DecrementAvailable(ctx context.Context, bookID int64) error {
	res, err := r.db.ExecContext(ctx,
		`UPDATE books SET available_copies = available_copies - 1, updated_at = ?
		 WHERE id = ? AND available_copies > 0`,
		time.Now().UTC(), bookID,
	)
	if err != nil {
		return fmt.Errorf("decrement available copies for book %d: %w", bookID, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("read rows affected: %w", err)
	}
	if n == 0 {
		return ErrNoCopiesAvailable
	}
	return nil
}

// IncrementAvailable releases one copy back on return. Capped at
// total_copies by the schema's CHECK constraint, so a double-return bug
// would fail loudly (constraint violation) instead of silently
// over-counting available copies.
func (r *BookRepository) IncrementAvailable(ctx context.Context, bookID int64) error {
	_, err := r.db.ExecContext(ctx,
		`UPDATE books SET available_copies = available_copies + 1, updated_at = ? WHERE id = ?`,
		time.Now().UTC(), bookID,
	)
	if err != nil {
		return fmt.Errorf("increment available copies for book %d: %w", bookID, err)
	}
	return nil
}

var (
	ErrDuplicateISBN     = errors.New("a book with this ISBN already exists")
	ErrNoCopiesAvailable = errors.New("no copies available")
	ErrCopiesBelowOnLoan = errors.New("total copies cannot be reduced below the number of copies currently on loan")
)

func IsUniqueViolation(err error) bool {
	return strings.Contains(err.Error(), "UNIQUE constraint failed")
}

func IsForeignKeyViolation(err error) bool {
	return strings.Contains(err.Error(), "FOREIGN KEY constraint failed")
}

func IsCheckViolation(err error) bool {
	return strings.Contains(err.Error(), "CHECK constraint failed")
}
