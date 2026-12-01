package supervisor

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgconn"
	"github.com/jackc/pgx/v4"
	"github.com/jackc/pgx/v4/log/logrusadapter"
	"github.com/jackc/pgx/v4/pgxpool"
	"github.com/samjbobb/mammoth/config"
	"github.com/samjbobb/mammoth/sync/service"
	"github.com/samjbobb/mammoth/sync/stream"
	"github.com/samjbobb/mammoth/target/snowflake"
	"github.com/samjbobb/mammoth/utils"
	"github.com/sirupsen/logrus"
)

type Supervisor struct{}

func NewSupervisor() *Supervisor {
	return &Supervisor{}
}

func (s *Supervisor) Run(ctx context.Context, configFile string) error {
	// handle interrupt signal
	ctx, cancel := context.WithCancel(context.Background())
	// Ensure the signal-watching goroutine below exits when Run returns, even without a signal.
	defer cancel()
	c := make(chan os.Signal, 1)
	signal.Notify(c, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(c)
	go func() {
		select {
		case <-c:
			cancel()
		case <-ctx.Done():
		}
	}()

	cfg, err := config.GetConf(config.DefaultConfig, configFile)
	if err != nil {
		logrus.WithError(err).Fatalln("getConf error")
	}
	if err = cfg.Validate(); err != nil {
		logrus.WithError(err).Fatalln("validate config error")
	}

	initLogger(cfg.Logger)

	// runServiceLoop is the restart loop. It is a package-level function so the restart semantics can be
	// exercised with fakes, without a live Postgres or Snowflake.
	return runServiceLoop(ctx, cfg, newServiceRunner(ctx, cfg), restartDelay)
}

// restartDelay is how long the supervisor waits before rebuilding the replication slot after a schema change.
const restartDelay = time.Second * 10

// serviceRunner creates and runs one instance of the sync service.
type serviceRunner func(ctx context.Context) (runErr error, cleanup func())

// newServiceRunner builds a runner that connects to Postgres and Snowflake. Cleanup releases whatever was
// constructed, even if construction only partially succeeded.
func newServiceRunner(ctx context.Context, cfg *config.Config) serviceRunner {
	return func(ctx context.Context) (error, func()) {
		pgxConn, replConn, err := initPgxConnections(ctx, cfg.Postgres)
		if err != nil {
			logrus.WithError(err).Fatalln("error creating postgres client")
		}
		sfConn, err := initSnowflakeConnection(cfg.Snowflake)
		if err != nil {
			if pgxConn != nil {
				pgxConn.Close()
			}
			if replConn != nil {
				_ = replConn.Close(context.Background())
			}
			logrus.WithError(err).Fatalln("error creating snowflake client")
		}
		snowflakePublisher, err := snowflake.NewTarget(ctx, sfConn, cfg.Snowflake.Database, cfg.Snowflake.Schema)
		if err != nil {
			if pgxConn != nil {
				pgxConn.Close()
			}
			if replConn != nil {
				_ = replConn.Close(context.Background())
			}
			_ = sfConn.Close()
			logrus.WithError(err).Fatalln("error creating snowflake target")
		}
		logrus.Infoln(snowflakePublisher)
		srv, err := service.NewService(cfg, pgxConn, replConn, snowflakePublisher)
		if err != nil {
			pgxConn.Close()
			_ = replConn.Close(context.Background())
			_ = sfConn.Close()
			logrus.WithError(err).Fatalln("error creating sync service")
		}
		return srv.Run(ctx), func() {
			// Always perform cleanup with a live context: after a signal the run context is already
			// cancelled, but the connections still need to be released.
			if err := srv.Stop(context.Background()); err != nil {
				logrus.WithError(err).Warnln("error stopping service")
			}
		}
	}
}

// runServiceLoop runs services until one of them terminates without requesting a restart. A service returns
// stream.ErrRelationChanged when the table schema changed; in that case it has already released its replication
// connection, pool, and target, and the loop waits briefly before creating a fresh service (and thus a fresh
// replication slot) that resumes from the last acknowledged LSN.
func runServiceLoop(ctx context.Context, cfg *config.Config, runner serviceRunner, delay time.Duration) error {
	for {
		runErr, cleanup := runner(ctx)
		if runErr == stream.ErrRelationChanged {
			cleanup()
			logrus.Infoln("sleeping before restarting after relation change")
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(delay):
			}
			continue
		}
		cleanup()
		return runErr
	}
}

func StreamToFile(ctx context.Context, configFile string, outFile string) error {
	cfg, err := config.GetConf(config.DefaultStreamToFileConfig, configFile)
	if err != nil {
		logrus.WithError(err).Fatalln("getConf error")
	}
	// Skip validating config so that partial config (omitting snowflake config) can be used

	initLogger(cfg.Logger)

	pgxConn, replConn, err := initPgxConnections(ctx, cfg.Postgres)
	if err != nil {
		logrus.WithError(err).Fatalln("error creating postgres client")
	}
	defer pgxConn.Close()
	defer func() {
		utils.PanicIfErr(replConn.Close(ctx))
	}()

	srm := stream.NewStream(pgxConn, replConn, nil, cfg.Postgres.SlotName, 0, 0, cfg.Sync.SkipAcknowledge)

	return srm.StreamToJSONLines(ctx, outFile)
}

// initLogger sets up logrus from the config
func initLogger(cfg config.LoggerCfg) {
	if cfg.JSON {
		logrus.SetFormatter(&logrus.JSONFormatter{})
		logrus.SetReportCaller(true)
	}
	level, err := logrus.ParseLevel(cfg.Level)
	if err != nil {
		logrus.Warnln("invalid log level in config", cfg.Level)
		level = logrus.InfoLevel
	}
	logrus.SetLevel(level)
	logrus.SetOutput(os.Stdout)
}

// initPgxConnections initialize db and replication connections.
func initPgxConnections(ctx context.Context, cfg config.PostgresCfg) (*pgxpool.Pool, *pgconn.PgConn, error) {
	var sep string
	if strings.Contains(cfg.Connection, "?") {
		sep = "&"
	} else {
		sep = "?"
	}
	replConnString := strings.Join([]string{cfg.Connection, "replication=database"}, sep)
	replConn, err := pgconn.Connect(ctx, replConnString)
	if err != nil {
		return nil, nil, fmt.Errorf("postgres connection error: %w", err)
	}
	connConfig, err := pgxpool.ParseConfig(cfg.Connection)
	if err != nil {
		_ = replConn.Close(context.Background())
		return nil, nil, err
	}
	connConfig.ConnConfig.Logger = logrusadapter.NewLogger(logrus.New())
	connConfig.ConnConfig.LogLevel = pgx.LogLevelWarn
	// Disable statement caching. Statement cache causes errors when running select * in the same connection
	// when the underlying table has changed
	connConfig.ConnConfig.BuildStatementCache = nil
	pgxConn, err := pgxpool.ConnectConfig(ctx, connConfig)
	if err != nil {
		_ = replConn.Close(context.Background())
		return nil, nil, err
	}
	return pgxConn, replConn, nil
}

func initSnowflakeConnection(cfg config.SnowflakeCfg) (*sql.DB, error) {
	joinChar := "?"
	if strings.Contains(cfg.Connection, "?") {
		joinChar = "&"
	}
	connStr := fmt.Sprintf("%s%sclient_session_keep_alive=true", cfg.Connection, joinChar)
	sf, err := sql.Open("snowflake", connStr)
	if err != nil {
		return nil, fmt.Errorf("could not connect to snowflake: %w", err)
	}
	return sf, nil
}
