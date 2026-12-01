// Command api is the Library Management Backend's single user-facing
// binary: with no arguments it runs the HTTP server (unchanged default,
// so existing `docker run`/compose invocations with no args keep
// working); with a subcommand it's a CLI or REPL client of that same
// REST API. See internal/cli.
package main

import "Library-Management-Backend/internal/cli"

func main() {
	cli.Execute()
}
