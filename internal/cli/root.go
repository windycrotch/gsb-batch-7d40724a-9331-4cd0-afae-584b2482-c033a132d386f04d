package cli

import (
	"encoding/json"
	"fmt"
	"os"

	"github.com/spf13/cobra"
)

const version = "1.0.0"

var (
	flagServerURL string
	flagToken     string
	flagNoColor   bool
)

// Execute is the api binary's single entry point. With no subcommand it
// behaves exactly like the pre-CLI binary always did (runs the HTTP
// server) — Dockerfile/docker-compose invoke `./api` with no arguments,
// so that default must never change. Every other invocation (`library
// books list`, `library repl`, ...) is a client of a *running* server's
// REST API, reachable via --server.
func Execute() {
	root := &cobra.Command{
		Use:     "library",
		Short:   "Library Management Backend — server, CLI, and REPL in one binary",
		Version: version,
		RunE: func(cmd *cobra.Command, args []string) error {
			return runServe()
		},
		PersistentPreRun: func(cmd *cobra.Command, args []string) {
			if flagNoColor {
				colorEnabled = false
			}
		},
		SilenceUsage: true,
		// Cobra's default error handling prints its own plain "Error:
		// ..." to stderr before returning the error up the call stack —
		// which would print *in addition to* our own colored fail()
		// message below, once for every failed command. We're the only
		// error-printer here.
		SilenceErrors: true,
	}

	root.PersistentFlags().StringVar(&flagServerURL, "server", envOr("LIBRARY_SERVER", "http://localhost:8080"), "API base URL (CLI/REPL modes)")
	root.PersistentFlags().StringVar(&flagToken, "token", "", "JWT token (defaults to the one saved by `login`, then $LIBRARY_TOKEN)")
	root.PersistentFlags().BoolVar(&flagNoColor, "no-color", false, "disable colored output (also respects $NO_COLOR)")

	root.AddCommand(newServeCmd())
	root.AddCommand(newLoginCmd())
	root.AddCommand(newAuthorsCmd())
	root.AddCommand(newBooksCmd())
	root.AddCommand(newBorrowersCmd())
	root.AddCommand(newLoansCmd())
	root.AddCommand(newReplCmd())

	if err := root.Execute(); err != nil {
		fmt.Fprintln(os.Stderr, fail(err.Error()))
		os.Exit(1)
	}
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// clientFromFlags builds a Client using --server/--token, falling back to
// $LIBRARY_TOKEN then the token file written by `login`.
func clientFromFlags() *Client {
	token := flagToken
	if token == "" {
		token = envOr("LIBRARY_TOKEN", "")
	}
	if token == "" {
		token = LoadToken()
	}
	return NewClient(flagServerURL, token)
}

func printJSON(v interface{}) error {
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n-1] + "…"
}
