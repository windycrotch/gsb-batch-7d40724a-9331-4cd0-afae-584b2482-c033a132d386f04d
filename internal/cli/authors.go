package cli

import (
	"fmt"
	"net/http"

	"github.com/spf13/cobra"
)

func (c *Client) ListAuthors() ([]Author, error) {
	resp, err := c.do(http.MethodGet, "/api/v1/authors?pageSize=100", nil, nil)
	if err != nil {
		return nil, err
	}
	if resp.status != http.StatusOK {
		return nil, resp.err()
	}
	var out dataEnvelope[[]Author]
	if err := resp.decode(&out); err != nil {
		return nil, err
	}
	return out.Data, nil
}

func (c *Client) GetAuthor(id string) (*Author, error) {
	resp, err := c.do(http.MethodGet, "/api/v1/authors/"+id, nil, nil)
	if err != nil {
		return nil, err
	}
	if resp.status != http.StatusOK {
		return nil, resp.err()
	}
	var out dataEnvelope[Author]
	if err := resp.decode(&out); err != nil {
		return nil, err
	}
	return &out.Data, nil
}

func (c *Client) CreateAuthor(name, bio string) (*Author, error) {
	resp, err := c.do(http.MethodPost, "/api/v1/authors", map[string]string{"name": name, "bio": bio}, nil)
	if err != nil {
		return nil, err
	}
	if resp.status != http.StatusCreated {
		return nil, resp.err()
	}
	var out dataEnvelope[Author]
	if err := resp.decode(&out); err != nil {
		return nil, err
	}
	return &out.Data, nil
}

func (c *Client) UpdateAuthor(id, name, bio string) (*Author, error) {
	resp, err := c.do(http.MethodPut, "/api/v1/authors/"+id, map[string]string{"name": name, "bio": bio}, nil)
	if err != nil {
		return nil, err
	}
	if resp.status != http.StatusOK {
		return nil, resp.err()
	}
	var out dataEnvelope[Author]
	if err := resp.decode(&out); err != nil {
		return nil, err
	}
	return &out.Data, nil
}

func (c *Client) DeleteAuthor(id string) error {
	resp, err := c.do(http.MethodDelete, "/api/v1/authors/"+id, nil, nil)
	if err != nil {
		return err
	}
	if resp.status != http.StatusNoContent {
		return resp.err()
	}
	return nil
}

func newAuthorsCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "authors",
		Short: "Manage authors (list, get, create, update, delete)",
	}
	cmd.AddCommand(newAuthorsListCmd(), newAuthorsGetCmd(), newAuthorsCreateCmd(), newAuthorsUpdateCmd(), newAuthorsDeleteCmd())
	return cmd
}

func newAuthorsListCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "list",
		Short: "List authors",
		RunE: func(cmd *cobra.Command, args []string) error {
			authors, err := clientFromFlags().ListAuthors()
			if err != nil {
				return err
			}
			if len(authors) == 0 {
				fmt.Println(dim("No authors found."))
				return nil
			}
			rows := make([]string, len(authors))
			for i, a := range authors {
				rows[i] = fmt.Sprintf("%d\t%s\t%s", a.ID, a.Name, truncate(a.Bio, 50))
			}
			renderTable("ID\tNAME\tBIO", rows)
			return nil
		},
	}
}

func newAuthorsGetCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "get <id>",
		Short: "Get an author by ID",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			author, err := clientFromFlags().GetAuthor(args[0])
			if err != nil {
				return err
			}
			return printJSON(author)
		},
	}
}

func newAuthorsCreateCmd() *cobra.Command {
	var name, bio string
	c := &cobra.Command{
		Use:   "create",
		Short: "Create an author",
		RunE: func(cmd *cobra.Command, args []string) error {
			if name == "" {
				return fmt.Errorf("--name is required")
			}
			author, err := clientFromFlags().CreateAuthor(name, bio)
			if err != nil {
				return err
			}
			fmt.Println(ok(fmt.Sprintf("Created author %s", cyan(fmt.Sprintf("#%d", author.ID)))))
			return printJSON(author)
		},
	}
	c.Flags().StringVar(&name, "name", "", "author name (required)")
	c.Flags().StringVar(&bio, "bio", "", "author bio")
	return c
}

func newAuthorsUpdateCmd() *cobra.Command {
	var name, bio string
	c := &cobra.Command{
		Use:   "update <id>",
		Short: "Update an author",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if name == "" {
				return fmt.Errorf("--name is required (update replaces the full record)")
			}
			author, err := clientFromFlags().UpdateAuthor(args[0], name, bio)
			if err != nil {
				return err
			}
			fmt.Println(ok(fmt.Sprintf("Updated author %s", cyan(fmt.Sprintf("#%d", author.ID)))))
			return printJSON(author)
		},
	}
	c.Flags().StringVar(&name, "name", "", "new name (required)")
	c.Flags().StringVar(&bio, "bio", "", "new bio")
	return c
}

func newAuthorsDeleteCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "delete <id>",
		Short: "Delete an author",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := clientFromFlags().DeleteAuthor(args[0]); err != nil {
				return err
			}
			fmt.Println(ok(fmt.Sprintf("Deleted author %s", cyan("#"+args[0]))))
			return nil
		},
	}
}
