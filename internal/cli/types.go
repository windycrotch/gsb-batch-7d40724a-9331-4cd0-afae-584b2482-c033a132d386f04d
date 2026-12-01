package cli

// These mirror the api's JSON response shapes just enough for CLI
// display purposes — not full internal/models reuse, since the CLI only
// ever needs to print them, not operate on them as domain objects.

type Author struct {
	ID   int64  `json:"id"`
	Name string `json:"name"`
	Bio  string `json:"bio,omitempty"`
}

type Book struct {
	ID              int64  `json:"id"`
	ISBN            string `json:"isbn"`
	Title           string `json:"title"`
	AuthorID        int64  `json:"authorId"`
	AuthorName      string `json:"authorName,omitempty"`
	Genre           string `json:"genre,omitempty"`
	PublishedYear   int    `json:"publishedYear,omitempty"`
	TotalCopies     int    `json:"totalCopies"`
	AvailableCopies int    `json:"availableCopies"`
}

type Borrower struct {
	ID    int64  `json:"id"`
	Name  string `json:"name"`
	Email string `json:"email"`
	Phone string `json:"phone,omitempty"`
}

type Loan struct {
	ID           int64  `json:"id"`
	BookID       int64  `json:"bookId"`
	BookTitle    string `json:"bookTitle,omitempty"`
	BorrowerID   int64  `json:"borrowerId"`
	BorrowerName string `json:"borrowerName,omitempty"`
	BorrowedAt   string `json:"borrowedAt"`
	DueAt        string `json:"dueAt"`
	ReturnedAt   string `json:"returnedAt,omitempty"`
	Status       string `json:"status"`
}

type dataEnvelope[T any] struct {
	Data T `json:"data"`
}
