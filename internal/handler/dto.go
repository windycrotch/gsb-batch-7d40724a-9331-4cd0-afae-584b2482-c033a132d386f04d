// DTOs (request bodies) are kept separate from internal/models — a
// client should never be able to set fields like ID/CreatedAt/
// AvailableCopies by including them in a request body (the classic
// mass-assignment mistake the original controllers.go made by
// json.Unmarshal-ing straight into the DB model). Each DTO exposes only
// the fields a client is actually allowed to set, validated via struct
// tags before ever reaching the service layer.
package handler

type LoginRequest struct {
	Username string `json:"username" validate:"required"`
	Password string `json:"password" validate:"required"`
}

type CreateAuthorRequest struct {
	Name string `json:"name" validate:"required,min=1,max=255"`
	Bio  string `json:"bio" validate:"omitempty,max=2000"`
}

type UpdateAuthorRequest struct {
	Name string `json:"name" validate:"required,min=1,max=255"`
	Bio  string `json:"bio" validate:"omitempty,max=2000"`
}

type CreateBookRequest struct {
	ISBN          string `json:"isbn" validate:"omitempty,max=20"`
	Title         string `json:"title" validate:"required,min=1,max=500"`
	AuthorID      int64  `json:"authorId" validate:"required,min=1"`
	Genre         string `json:"genre" validate:"omitempty,max=100"`
	PublishedYear int    `json:"publishedYear" validate:"omitempty,min=0,max=2100"`
	TotalCopies   int    `json:"totalCopies" validate:"omitempty,min=1,max=100000"`
}

type UpdateBookRequest struct {
	ISBN          string `json:"isbn" validate:"omitempty,max=20"`
	Title         string `json:"title" validate:"required,min=1,max=500"`
	AuthorID      int64  `json:"authorId" validate:"required,min=1"`
	Genre         string `json:"genre" validate:"omitempty,max=100"`
	PublishedYear int    `json:"publishedYear" validate:"omitempty,min=0,max=2100"`
	TotalCopies   int    `json:"totalCopies" validate:"required,min=1,max=100000"`
}

type CreateBorrowerRequest struct {
	Name  string `json:"name" validate:"required,min=1,max=255"`
	Email string `json:"email" validate:"required,email"`
	Phone string `json:"phone" validate:"omitempty,max=30"`
}

type UpdateBorrowerRequest struct {
	Name  string `json:"name" validate:"required,min=1,max=255"`
	Email string `json:"email" validate:"required,email"`
	Phone string `json:"phone" validate:"omitempty,max=30"`
}

type BorrowRequest struct {
	BookID         int64 `json:"bookId" validate:"required,min=1"`
	BorrowerID     int64 `json:"borrowerId" validate:"required,min=1"`
	LoanPeriodDays int   `json:"loanPeriodDays" validate:"omitempty,min=1,max=365"`

	// RequestID lets a client retry safely: a duplicate submission carrying
	// the same identifier is answered with the first request's result
	// instead of checking out a second copy. The Idempotency-Key header is
	// equivalent and takes precedence when both are present.
	RequestID string `json:"requestId" validate:"omitempty,max=255"`
}
