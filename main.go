package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"path"
	"syscall"
	"time"

	_ "embed"

	"github.com/chainbound/apollo/chainservice"
	"github.com/chainbound/apollo/db"
	"github.com/chainbound/apollo/dsl"
	"github.com/chainbound/apollo/log"
	"github.com/chainbound/apollo/output"
	"github.com/chainbound/apollo/types"
	"github.com/rs/zerolog"

	"github.com/urfave/cli/v2"
)

//go:embed config.example.yml
var cfg []byte

//go:embed schema.example.hcl
var schema []byte

var logger zerolog.Logger

func main() {
	var opts types.ApolloOpts
	logger = log.NewLogger("main")

	app := &cli.App{
		Name:  "apollo",
		Usage: "Run the chain analyzer",
		Flags: BuildFlags(&opts),
		Commands: []*cli.Command{
			{
				Name:  "init",
				Usage: "Initialize apollo by creating the configs",
				Action: func(c *cli.Context) error {
					if err := Init(); err != nil {
						return err
					}

					return nil
				},
			},
		},
		Action: func(c *cli.Context) error {
			err := Run(opts)
			return err
		},
	}

	err := app.Run(os.Args)

	if err != nil {
		// cli.Exit errors carry their own non-zero exit code and terminate via
		// OsExiter; any other error falls through and exits non-zero below.
		// Fatal query errors (exhausted shard retries / reconnects) therefore
		// terminate non-zero while results already written remain intact.
		if _, ok := err.(cli.ExitCoder); ok {
			cli.HandleExitCoder(err)
		}
		logger.Fatal().Err(err).Msg("running app")
	}
}

func Init() error {
	p, err := os.UserConfigDir()
	if err != nil {
		return err
	}

	dirPath := path.Join(p, "apollo")
	_, err = os.Stat(dirPath)
	if os.IsNotExist(err) {
		err := os.MkdirAll(dirPath, 0744)
		if err != nil {
			return err
		}
	}

	configPath := path.Join(dirPath, "config.yml")
	if err := os.WriteFile(configPath, cfg, 0644); err != nil {
		return err
	}
	fmt.Println("config written", configPath)

	schemaPath := path.Join(dirPath, "schema.hcl")
	if err := os.WriteFile(schemaPath, schema, 0644); err != nil {
		return err
	}
	fmt.Println("schema written", schemaPath)

	return nil
}

func Run(opts types.ApolloOpts) error {
	lvl := zerolog.Level(int8(opts.LogLevel))
	logger.Info().Int("log_level", int(lvl)).Msg("logger")
	zerolog.SetGlobalLevel(lvl)

	var pdb *db.DB

	confDir, err := ConfigDir()
	if err != nil {
		return err
	}

	confPath, err := ConfigPath()
	if err != nil {
		return err
	}

	cfg, err := NewConfig(confPath)
	if err != nil {
		return err
	}

	schema, err := dsl.NewSchema(confDir)
	if err != nil {
		return err
	}

	// Validate the schema
	if err := schema.Validate(opts); err != nil {
		return err
	}

	cfg.DbSettings.DefaultTimeout = time.Second * 20

	if opts.Db {
		pdb, err = db.NewDB(cfg.DbSettings).Connect()
		if err != nil {
			return err
		}
	}

	defaultTimeout := time.Second * 30

	service := chainservice.NewChainService(defaultTimeout, opts.RateLimit, opts.LogParts, cfg.Rpc).
		WithShardRetries(opts.ShardRetries).
		WithReconnects(opts.MaxReconnects, opts.ReconnectBackoff)

	// Root context: cancelled on interrupt/SIGTERM. There is deliberately no
	// timeout so long backfills can run to completion; cancellation only
	// requests a graceful stop.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	setupCloseHandler(service, stop)

	out := output.NewOutputHandler()

	if opts.Db {
		out = out.WithDB(pdb)
	}

	if opts.Csv {
		out = out.WithCsv(output.NewCsvHandler())
	}

	if opts.Stdout {
		out = out.WithStdOut()
	}

	// First check if there are any methods to be called, it might just be events
	chainResults := make(chan types.CallResult)

	runErr := make(chan error, 1)
	go func() {
		runErr <- service.Start(ctx, schema, opts, chainResults)
	}()

	// Single writer: drain every query's results. The output handler is
	// idempotent, so retries and the backfill -> realtime switch never
	// produce duplicate rows.
	var handlerErr error
drain:
	for res := range chainResults {
		if res.Err != nil {
			logger.Warn().Str("chain", string(res.Chain)).Msg(res.Err.Error())
			continue
		}

		save, err := schema.EvalSave(service, res)
		if err != nil {
			handlerErr = fmt.Errorf("evaluating save block: %w", err)
			// Stop the service so the fan-in's shutdown branch drains the
			// query channels instead of blocking on an unconsumed channel.
			stop()
			break drain
		}

		// Result got filtered out
		if save == nil {
			continue
		}

		if err := out.HandleResult(res.QueryName, res, save); err != nil {
			handlerErr = fmt.Errorf("handling result: %w", err)
			stop()
			break drain
		}
	}

	if csv := out.CsvCloser(); csv != nil {
		if err := csv.Close(); err != nil {
			logger.Warn().Err(err).Msg("closing csv files")
		}
	}

	service.DumpMetrics()

	// Wait for the service to fully stop (all in-flight work drained).
	svcErr := <-runErr

	if handlerErr != nil {
		return handlerErr
	}
	if svcErr != nil {
		// Fatal query failure(s): already-written results are retained and
		// the process exits non-zero.
		return cli.Exit(svcErr, 1)
	}
	return nil
}

// setupCloseHandler installs a second signal handler that marks the service as
// shutting down. The context cancellation (from signal.NotifyContext) is what
// actually stops new requests and drains in-flight work; this handler only
// logs the event for visibility.
func setupCloseHandler(svc *chainservice.ChainService, stop context.CancelFunc) {
	c := make(chan os.Signal, 1)
	signal.Notify(c, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-c
		logger.Warn().Msg("interrupt received, stopping new requests and draining in-flight results...")
		svc.Shutdown()
		stop()
	}()
}
