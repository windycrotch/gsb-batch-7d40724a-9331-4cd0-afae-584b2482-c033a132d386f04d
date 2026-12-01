package main

import (
	"time"

	"github.com/chainbound/apollo/types"
	"github.com/urfave/cli/v2"
)

func BuildFlags(opts *types.ApolloOpts) []cli.Flag {
	return []cli.Flag{
		&cli.BoolFlag{
			Name:        "realtime",
			Aliases:     []string{"R"},
			Usage:       "Run apollo in realtime (subscription) mode only",
			Destination: &opts.Realtime,
		},
		&cli.BoolFlag{
			Name:        "backfill",
			Aliases:     []string{"B"},
			Usage:       "Backfill historical data first, then seamlessly switch to realtime",
			Destination: &opts.Backfill,
		},
		&cli.BoolFlag{
			Name:        "db",
			Usage:       "Save results in database",
			Destination: &opts.Db,
		},
		&cli.BoolFlag{
			Name:        "csv",
			Usage:       "Save results in csv file",
			Destination: &opts.Csv,
		},
		&cli.BoolFlag{
			Name:        "stdout",
			Usage:       "Print to stdout",
			Destination: &opts.Stdout,
		},
		&cli.IntFlag{
			Name:        "rate-limit",
			Usage:       "Rate limit `RPS` in max requests per second",
			Destination: &opts.RateLimit,
			Value:       100,
		},
		&cli.IntFlag{
			Name:        "log-level",
			Usage:       "Log level from -1 to 5",
			Destination: &opts.LogLevel,
			Value:       1,
		},
		&cli.IntFlag{
			Name:        "log-parts",
			Usage:       "Amount of parts to filter logs in",
			Destination: &opts.LogParts,
			Value:       50,
		},
		&cli.IntFlag{
			Name:        "shard-retries",
			Usage:       "Max retries for a single historical block-range shard before the query fails",
			Destination: &opts.ShardRetries,
			Value:       5,
		},
		&cli.IntFlag{
			Name:        "max-reconnects",
			Usage:       "Max realtime subscription reconnect attempts before exiting with a non-zero status",
			Destination: &opts.MaxReconnects,
			Value:       5,
		},
		&cli.DurationFlag{
			Name:        "reconnect-backoff",
			Usage:       "Base backoff between subscription reconnect attempts (doubles each attempt)",
			Destination: &opts.ReconnectBackoff,
			Value:       2 * time.Second,
		},
	}
}
