package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/shi-gg/linkdave/server/audio/source"
	"github.com/shi-gg/linkdave/server/sentry"
	"github.com/shi-gg/linkdave/server/server"
	"github.com/shi-gg/linkdave/server/voice"
)

const (
	DRAIN_TIMEOUT_SEC  = 30
	POLL_INTERVAL      = 500 * time.Millisecond
	SHUTDOWN_GRACE_SEC = 5
)

// playerCounter is the subset of the server the drain loop needs.
type playerCounter interface {
	PlayerCount() int
}

// waitForDrain blocks until no players remain or the deadline expires.
// It reports an error on timeout so the caller can log a forced shutdown.
func waitForDrain(ctx context.Context, players playerCounter, interval time.Duration, logger *slog.Logger) error {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			remaining := players.PlayerCount()
			if remaining == 0 {
				logger.Info("all players migrated successfully")
				return nil
			}
			logger.Info("waiting for player migration", slog.Int("remaining_players", remaining))
		}
	}
}

var (
	version  = ""
	password = os.Getenv("LINKDAVE_PASSWORD")
)

func main() {
	handler := slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: getLogLevel()})
	logger := slog.New(sentry.NewHandler(handler))
	slog.SetDefault(logger)

	sentry.Init(os.Getenv("SENTRY_DSN"), version)
	defer sentry.Flush(2 * time.Second)

	logger.Info("starting linkdave", slog.String("version", version))
	source.SetVersion(version)

	manager := voice.NewManager(logger)

	port := getPort()
	server := server.NewServer(logger, manager, version, password)
	mux := http.NewServeMux()

	mux.HandleFunc("/ws", server.HandleWebSocket)
	server.RegisterRoutes(mux)

	httpServer := &http.Server{
		Addr:         port,
		Handler:      mux,
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 15 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	errChan := make(chan error, 1)

	go func() {
		logger.Info("server listening", slog.String("addr", port))
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			errChan <- err
		}
	}()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	select {
	case sig := <-sigChan:
		logger.Info("received shutdown signal", slog.String("signal", sig.String()))
	case err := <-errChan:
		logger.Error("server error", slog.Any("error", err))
	}

	server.Drain("shutdown", int64(DRAIN_TIMEOUT_SEC))

	drainCtx, drainCancel := context.WithTimeout(context.Background(), DRAIN_TIMEOUT_SEC*time.Second)
	defer drainCancel()

	if err := waitForDrain(drainCtx, server, POLL_INTERVAL, logger); err != nil {
		logger.Warn("drain timeout reached, forcing shutdown")
	}

	ctx, cancel := context.WithTimeout(context.Background(), SHUTDOWN_GRACE_SEC*time.Second)
	defer cancel()

	logger.Info("shutting down servers...")
	manager.Close()

	if err := httpServer.Shutdown(ctx); err != nil {
		logger.Error("server shutdown error", slog.Any("error", err))
	}

	logger.Info("linkdave stopped")
}

func getLogLevel() slog.Level {
	switch os.Getenv("LINKDAVE_LOG_LEVEL") {
	case "DEBUG":
		return slog.LevelDebug
	case "WARN":
		return slog.LevelWarn
	case "ERROR":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

func getPort() string {
	port := os.Getenv("LINKDAVE_PORT")
	if port != "" {
		return ":" + port
	}

	return ":8080"
}
