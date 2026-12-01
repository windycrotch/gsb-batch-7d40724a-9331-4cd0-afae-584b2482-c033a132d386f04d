package cli

import (
	"bytes"
	"fmt"
	"net/http"
	"strings"
	"text/tabwriter"

	"github.com/spf13/cobra"
)

func (c *Client) ListLoans() ([]Loan, error) {
	resp, err := c.do(http.MethodGet, "/api/v1/loans?pageSize=100", nil, nil)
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

func (c *Client) GetLoan(id string) (*Loan, error) {
	resp, err := c.do(http.MethodGet, "/api/v1/loans/"+id, nil, nil)
	if err != nil {
		return nil, err
	}
	if resp.status != http.StatusOK {
		return nil, resp.err()
	}
	var out dataEnvelope[Loan]
	if err := resp.decode(&out); err != nil {
		return nil, err
	}
	return &out.Data, nil
}

func (c *Client) Borrow(bookID, borrowerID int64, loanPeriodDays int) (*Loan, error) {
	resp, err := c.do(http.MethodPost, "/api/v1/loans", map[string]interface{}{
		"bookId": bookID, "borrowerId": borrowerID, "loanPeriodDays": loanPeriodDays,
	}, nil)
	if err != nil {
		return nil, err
	}
	if resp.status != http.StatusCreated {
		return nil, resp.err()
	}
	var out dataEnvelope[Loan]
	if err := resp.decode(&out); err != nil {
		return nil, err
	}
	return &out.Data, nil
}

func (c *Client) Return(id string) (*Loan, error) {
	resp, err := c.do(http.MethodPost, "/api/v1/loans/"+id+"/return", nil, nil)
	if err != nil {
		return nil, err
	}
	if resp.status != http.StatusOK {
		return nil, resp.err()
	}
	var out dataEnvelope[Loan]
	if err := resp.decode(&out); err != nil {
		return nil, err
	}
	return &out.Data, nil
}

func printLoansTable(loans []Loan) {
	// Formatted separately from renderTable (rather than reusing it) so
	// the trailing STATUS column can also be colorized by value — same
	// "align with plain text, colorize afterward" approach: tabwriter
	// sizes columns from byte length, so injecting ANSI codes before
	// formatting would break alignment.
	var buf bytes.Buffer
	w := tabwriter.NewWriter(&buf, 0, 2, 2, ' ', 0)
	_, _ = fmt.Fprintln(w, "ID\tBOOK\tBORROWER\tDUE\tSTATUS")
	for _, l := range loans {
		_, _ = fmt.Fprintf(w, "%d\t%d\t%d\t%s\t%s\n", l.ID, l.BookID, l.BorrowerID, l.DueAt, l.Status)
	}
	_ = w.Flush()

	lines := strings.Split(strings.TrimRight(buf.String(), "\n"), "\n")
	for i, line := range lines {
		if i == 0 {
			fmt.Println(bold(line))
			continue
		}
		fmt.Println(colorizeLoanRow(line))
	}
}

func colorizeLoanRow(line string) string {
	idEnd := strings.IndexByte(line, ' ')
	if idEnd < 0 {
		return line
	}
	line = cyan(line[:idEnd]) + line[idEnd:]

	lastSpace := strings.LastIndexByte(line, ' ')
	if lastSpace < 0 {
		return line
	}
	status := line[lastSpace+1:]
	return line[:lastSpace+1] + statusColor(status)(status)
}

func newLoansCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "loans",
		Short: "Manage loans (list, get, borrow, return)",
	}
	cmd.AddCommand(newLoansListCmd(), newLoansGetCmd(), newLoansBorrowCmd(), newLoansReturnCmd())
	return cmd
}

func newLoansListCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "list",
		Short: "List loans",
		RunE: func(cmd *cobra.Command, args []string) error {
			loans, err := clientFromFlags().ListLoans()
			if err != nil {
				return err
			}
			if len(loans) == 0 {
				fmt.Println(dim("No loans found."))
				return nil
			}
			printLoansTable(loans)
			return nil
		},
	}
}

func newLoansGetCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "get <id>",
		Short: "Get a loan by ID",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			loan, err := clientFromFlags().GetLoan(args[0])
			if err != nil {
				return err
			}
			return printJSON(loan)
		},
	}
}

func newLoansBorrowCmd() *cobra.Command {
	var bookID, borrowerID int64
	var days int
	c := &cobra.Command{
		Use:   "borrow",
		Short: "Check out a book to a borrower",
		RunE: func(cmd *cobra.Command, args []string) error {
			if bookID == 0 || borrowerID == 0 {
				return fmt.Errorf("--book-id and --borrower-id are required")
			}
			loan, err := clientFromFlags().Borrow(bookID, borrowerID, days)
			if err != nil {
				return err
			}
			fmt.Println(ok(fmt.Sprintf("Checked out book %s to borrower %s — loan %s, due %s",
				cyan(fmt.Sprintf("#%d", bookID)), cyan(fmt.Sprintf("#%d", borrowerID)), cyan(fmt.Sprintf("#%d", loan.ID)), yellow(loan.DueAt))))
			return printJSON(loan)
		},
	}
	c.Flags().Int64Var(&bookID, "book-id", 0, "book ID (required)")
	c.Flags().Int64Var(&borrowerID, "borrower-id", 0, "borrower ID (required)")
	c.Flags().IntVar(&days, "days", 14, "loan period in days")
	return c
}

func newLoansReturnCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "return <id>",
		Short: "Return a checked-out book",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			loan, err := clientFromFlags().Return(args[0])
			if err != nil {
				return err
			}
			fmt.Println(ok(fmt.Sprintf("Returned loan %s", cyan("#"+args[0]))))
			return printJSON(loan)
		},
	}
}
