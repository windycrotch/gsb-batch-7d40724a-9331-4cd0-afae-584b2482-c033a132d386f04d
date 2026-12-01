package cli

import (
	"fmt"
	"net/http"

	"github.com/spf13/cobra"
)

func (c *Client) ListBorrowers() ([]Borrower, error) {
	resp, err := c.do(http.MethodGet, "/api/v1/borrowers?pageSize=100", nil, nil)
	if err != nil {
		return nil, err
	}
	if resp.status != http.StatusOK {
		return nil, resp.err()
	}
	var out dataEnvelope[[]Borrower]
	if err := resp.decode(&out); err != nil {
		return nil, err
	}
	return out.Data, nil
}

func (c *Client) GetBorrower(id string) (*Borrower, error) {
	resp, err := c.do(http.MethodGet, "/api/v1/borrowers/"+id, nil, nil)
	if err != nil {
		return nil, err
	}
	if resp.status != http.StatusOK {
		return nil, resp.err()
	}
	var out dataEnvelope[Borrower]
	if err := resp.decode(&out); err != nil {
		return nil, err
	}
	return &out.Data, nil
}

func (c *Client) CreateBorrower(name, email, phone string) (*Borrower, error) {
	resp, err := c.do(http.MethodPost, "/api/v1/borrowers", map[string]string{"name": name, "email": email, "phone": phone}, nil)
	if err != nil {
		return nil, err
	}
	if resp.status != http.StatusCreated {
		return nil, resp.err()
	}
	var out dataEnvelope[Borrower]
	if err := resp.decode(&out); err != nil {
		return nil, err
	}
	return &out.Data, nil
}

func (c *Client) UpdateBorrower(id, name, email, phone string) (*Borrower, error) {
	resp, err := c.do(http.MethodPut, "/api/v1/borrowers/"+id, map[string]string{"name": name, "email": email, "phone": phone}, nil)
	if err != nil {
		return nil, err
	}
	if resp.status != http.StatusOK {
		return nil, resp.err()
	}
	var out dataEnvelope[Borrower]
	if err := resp.decode(&out); err != nil {
		return nil, err
	}
	return &out.Data, nil
}

func (c *Client) DeleteBorrower(id string) error {
	resp, err := c.do(http.MethodDelete, "/api/v1/borrowers/"+id, nil, nil)
	if err != nil {
		return err
	}
	if resp.status != http.StatusNoContent {
		return resp.err()
	}
	return nil
}

func (c *Client) ListBorrowerLoans(id string) ([]Loan, error) {
	resp, err := c.do(http.MethodGet, "/api/v1/borrowers/"+id+"/loans?pageSize=100", nil, nil)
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

func newBorrowersCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "borrowers",
		Short: "Manage borrowers (list, get, create, update, delete, loans)",
	}
	cmd.AddCommand(newBorrowersListCmd(), newBorrowersGetCmd(), newBorrowersCreateCmd(), newBorrowersUpdateCmd(), newBorrowersDeleteCmd(), newBorrowersLoansCmd())
	return cmd
}

func newBorrowersListCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "list",
		Short: "List borrowers",
		RunE: func(cmd *cobra.Command, args []string) error {
			borrowers, err := clientFromFlags().ListBorrowers()
			if err != nil {
				return err
			}
			if len(borrowers) == 0 {
				fmt.Println(dim("No borrowers found."))
				return nil
			}
			rows := make([]string, len(borrowers))
			for i, b := range borrowers {
				rows[i] = fmt.Sprintf("%d\t%s\t%s\t%s", b.ID, b.Name, b.Email, b.Phone)
			}
			renderTable("ID\tNAME\tEMAIL\tPHONE", rows)
			return nil
		},
	}
}

func newBorrowersGetCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "get <id>",
		Short: "Get a borrower by ID",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			borrower, err := clientFromFlags().GetBorrower(args[0])
			if err != nil {
				return err
			}
			return printJSON(borrower)
		},
	}
}

func newBorrowersCreateCmd() *cobra.Command {
	var name, email, phone string
	c := &cobra.Command{
		Use:   "create",
		Short: "Create a borrower",
		RunE: func(cmd *cobra.Command, args []string) error {
			if name == "" || email == "" {
				return fmt.Errorf("--name and --email are required")
			}
			borrower, err := clientFromFlags().CreateBorrower(name, email, phone)
			if err != nil {
				return err
			}
			fmt.Println(ok(fmt.Sprintf("Created borrower %s", cyan(fmt.Sprintf("#%d", borrower.ID)))))
			return printJSON(borrower)
		},
	}
	c.Flags().StringVar(&name, "name", "", "borrower name (required)")
	c.Flags().StringVar(&email, "email", "", "borrower email (required)")
	c.Flags().StringVar(&phone, "phone", "", "borrower phone")
	return c
}

func newBorrowersUpdateCmd() *cobra.Command {
	var name, email, phone string
	c := &cobra.Command{
		Use:   "update <id>",
		Short: "Update a borrower",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if name == "" || email == "" {
				return fmt.Errorf("--name and --email are required (update replaces the full record)")
			}
			borrower, err := clientFromFlags().UpdateBorrower(args[0], name, email, phone)
			if err != nil {
				return err
			}
			fmt.Println(ok(fmt.Sprintf("Updated borrower %s", cyan(fmt.Sprintf("#%d", borrower.ID)))))
			return printJSON(borrower)
		},
	}
	c.Flags().StringVar(&name, "name", "", "new name (required)")
	c.Flags().StringVar(&email, "email", "", "new email (required)")
	c.Flags().StringVar(&phone, "phone", "", "new phone")
	return c
}

func newBorrowersDeleteCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "delete <id>",
		Short: "Delete a borrower",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := clientFromFlags().DeleteBorrower(args[0]); err != nil {
				return err
			}
			fmt.Println(ok(fmt.Sprintf("Deleted borrower %s", cyan("#"+args[0]))))
			return nil
		},
	}
}

func newBorrowersLoansCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "loans <id>",
		Short: "List loan history for a borrower",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			loans, err := clientFromFlags().ListBorrowerLoans(args[0])
			if err != nil {
				return err
			}
			if len(loans) == 0 {
				fmt.Println(dim("No loans found for this borrower."))
				return nil
			}
			printLoansTable(loans)
			return nil
		},
	}
}
