package cli

import (
	"fmt"
	"net/http"

	"github.com/spf13/cobra"
)

// Login exchanges credentials for a JWT via POST /api/v1/auth/login.
func (c *Client) Login(username, password string) (token string, err error) {
	resp, err := c.do(http.MethodPost, "/api/v1/auth/login", map[string]string{
		"username": username, "password": password,
	}, nil)
	if err != nil {
		return "", err
	}
	if resp.status != http.StatusOK {
		return "", resp.err()
	}
	var out dataEnvelope[struct {
		Token string `json:"token"`
	}]
	if err := resp.decode(&out); err != nil {
		return "", err
	}
	return out.Data.Token, nil
}

func newLoginCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "login <username> <password>",
		Short: "Log in and save the JWT for later CLI commands",
		Args:  cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			c := clientFromFlags()
			token, err := c.Login(args[0], args[1])
			if err != nil {
				return err
			}
			if err := SaveToken(token); err != nil {
				return fmt.Errorf("login succeeded but failed to save token: %w", err)
			}
			fmt.Println(ok(fmt.Sprintf("Logged in as %s", bold(args[0]))))
			fmt.Println(dim("Token saved to ~/.library-cli/token"))
			return nil
		},
	}
}
