package cli

import (
	"fmt"
	"net/http"

	"github.com/spf13/cobra"
)

func (c *Client) ListBooks() ([]Book, error) {
	resp, err := c.do(http.MethodGet, "/api/v1/books?pageSize=100", nil, nil)
	if err != nil {
		return nil, err
	}
	if resp.status != http.StatusOK {
		return nil, resp.err()
	}
	var out dataEnvelope[[]Book]
	if err := resp.decode(&out); err != nil {
		return nil, err
	}
	return out.Data, nil
}

func (c *Client) GetBook(id string) (*Book, error) {
	resp, err := c.do(http.MethodGet, "/api/v1/books/"+id, nil, nil)
	if err != nil {
		return nil, err
	}
	if resp.status != http.StatusOK {
		return nil, resp.err()
	}
	var out dataEnvelope[Book]
	if err := resp.decode(&out); err != nil {
		return nil, err
	}
	return &out.Data, nil
}

func (c *Client) CreateBook(b Book) (*Book, error) {
	resp, err := c.do(http.MethodPost, "/api/v1/books", map[string]interface{}{
		"isbn": b.ISBN, "title": b.Title, "authorId": b.AuthorID,
		"genre": b.Genre, "publishedYear": b.PublishedYear, "totalCopies": b.TotalCopies,
	}, nil)
	if err != nil {
		return nil, err
	}
	if resp.status != http.StatusCreated {
		return nil, resp.err()
	}
	var out dataEnvelope[Book]
	if err := resp.decode(&out); err != nil {
		return nil, err
	}
	return &out.Data, nil
}

func (c *Client) UpdateBook(id string, b Book) (*Book, error) {
	resp, err := c.do(http.MethodPut, "/api/v1/books/"+id, map[string]interface{}{
		"isbn": b.ISBN, "title": b.Title, "authorId": b.AuthorID,
		"genre": b.Genre, "publishedYear": b.PublishedYear, "totalCopies": b.TotalCopies,
	}, nil)
	if err != nil {
		return nil, err
	}
	if resp.status != http.StatusOK {
		return nil, resp.err()
	}
	var out dataEnvelope[Book]
	if err := resp.decode(&out); err != nil {
		return nil, err
	}
	return &out.Data, nil
}

func (c *Client) DeleteBook(id string) error {
	resp, err := c.do(http.MethodDelete, "/api/v1/books/"+id, nil, nil)
	if err != nil {
		return err
	}
	if resp.status != http.StatusNoContent {
		return resp.err()
	}
	return nil
}

func (c *Client) ListBookLoans(id string) ([]Loan, error) {
	resp, err := c.do(http.MethodGet, "/api/v1/books/"+id+"/loans?pageSize=100", nil, nil)
	if err != nil {
		return nil, err
	}
	if resp.status != http.StatusOK {
		return nil, resp.err()
	}
	var out dataEnvelope[[]Loan]
	if err := resp.decode(&out); err != nil {
		return nil, err
	}
	return out.Data, nil
}

func printBooksTable(books []Book) {
	rows := make([]string, len(books))
	for i, b := range books {
		rows[i] = fmt.Sprintf("%d\t%s\t%d\t%d\t%d", b.ID, truncate(b.Title, 40), b.AuthorID, b.TotalCopies, b.AvailableCopies)
	}
	renderTable("ID\tTITLE\tAUTHOR\tCOPIES\tAVAILABLE", rows)
}

func newBooksCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "books",
		Short: "Manage books (list, get, create, update, delete, loans)",
	}
	cmd.AddCommand(newBooksListCmd(), newBooksGetCmd(), newBooksCreateCmd(), newBooksUpdateCmd(), newBooksDeleteCmd(), newBooksLoansCmd())
	return cmd
}

func newBooksListCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "list",
		Short: "List books",
		RunE: func(cmd *cobra.Command, args []string) error {
			books, err := clientFromFlags().ListBooks()
			if err != nil {
				return err
			}
			if len(books) == 0 {
				fmt.Println(dim("No books found."))
				return nil
			}
			printBooksTable(books)
			return nil
		},
	}
}

func newBooksGetCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "get <id>",
		Short: "Get a book by ID",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			book, err := clientFromFlags().GetBook(args[0])
			if err != nil {
				return err
			}
			return printJSON(book)
		},
	}
}

func bookFlags(c *cobra.Command, b *Book) {
	c.Flags().StringVar(&b.ISBN, "isbn", "", "ISBN")
	c.Flags().StringVar(&b.Title, "title", "", "title (required)")
	c.Flags().Int64Var(&b.AuthorID, "author-id", 0, "author ID (required)")
	c.Flags().StringVar(&b.Genre, "genre", "", "genre")
	c.Flags().IntVar(&b.PublishedYear, "year", 0, "published year")
	c.Flags().IntVar(&b.TotalCopies, "copies", 1, "total copies")
}

func newBooksCreateCmd() *cobra.Command {
	var b Book
	c := &cobra.Command{
		Use:   "create",
		Short: "Create a book",
		RunE: func(cmd *cobra.Command, args []string) error {
			if b.Title == "" || b.AuthorID == 0 {
				return fmt.Errorf("--title and --author-id are required")
			}
			book, err := clientFromFlags().CreateBook(b)
			if err != nil {
				return err
			}
			fmt.Println(ok(fmt.Sprintf("Created book %s", cyan(fmt.Sprintf("#%d", book.ID)))))
			return printJSON(book)
		},
	}
	bookFlags(c, &b)
	return c
}

func newBooksUpdateCmd() *cobra.Command {
	var b Book
	c := &cobra.Command{
		Use:   "update <id>",
		Short: "Update a book (full replace — pass every field you want to keep)",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if b.Title == "" || b.AuthorID == 0 {
				return fmt.Errorf("--title and --author-id are required")
			}
			book, err := clientFromFlags().UpdateBook(args[0], b)
			if err != nil {
				return err
			}
			fmt.Println(ok(fmt.Sprintf("Updated book %s", cyan(fmt.Sprintf("#%d", book.ID)))))
			return printJSON(book)
		},
	}
	bookFlags(c, &b)
	return c
}

func newBooksDeleteCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "delete <id>",
		Short: "Delete a book",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := clientFromFlags().DeleteBook(args[0]); err != nil {
				return err
			}
			fmt.Println(ok(fmt.Sprintf("Deleted book %s", cyan("#"+args[0]))))
			return nil
		},
	}
}

func newBooksLoansCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "loans <id>",
		Short: "List loan history for a book",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			loans, err := clientFromFlags().ListBookLoans(args[0])
			if err != nil {
				return err
			}
			if len(loans) == 0 {
				fmt.Println(dim("No loans found for this book."))
				return nil
			}
			printLoansTable(loans)
			return nil
		},
	}
}
