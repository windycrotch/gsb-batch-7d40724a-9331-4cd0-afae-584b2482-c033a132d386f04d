package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/ilyxenc/rattle/internal/config"
	"github.com/ilyxenc/rattle/internal/database"
	"github.com/ilyxenc/rattle/internal/docker"
	"github.com/ilyxenc/rattle/internal/logger"
	"github.com/ilyxenc/rattle/internal/managers"
	"github.com/ilyxenc/rattle/internal/rules"
	"github.com/ilyxenc/rattle/internal/scanner"
	"github.com/ilyxenc/rattle/internal/telegram"
)

func main() {
	// Load environment configuration from .env or system
	config.Load()
	// Initialize the global logger
	logger.Init("./logs/rattle.log")
	defer logger.Log.Sync() // Flush logs on shutdown

	// Connect to database
	if err := database.Connect(); err != nil {
		logger.Log.Fatal("Failed to connect to database:", err)
	}
	// Run migrations
	if err := database.AutoMigrate(); err != nil {
		logger.Log.Fatal("Failed to migrate database:", err)
	}
	// Initialize data (chat IDs, patterns, exclusions)
	if err := database.Initialize(); err != nil {
		logger.Log.Fatal("Failed to initialize database data:", err)
	}

	// Context cancelled on interrupt or SIGTERM — shared by all components.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Register observers for chat IDs and the legacy rule caches, and start the
	// 15s polling fallback. The rule watchers also kick the atomic snapshot
	// store through the hook installed below.
	managers.Init()

	// Initialize Telegram client
	telegram.Init()

	// Log and notify that Rattle has started (bounded so an unreachable
	// Telegram API cannot delay startup indefinitely).
	logger.Log.Infof("🚀 Rattle started in %s mode", config.Cfg.Env)
	startupCtx, cancelStartup := context.WithTimeout(context.Background(), 8*time.Second)
	if err := telegram.NotifyContext(startupCtx, telegram.Notification{
		Type: telegram.NotificationStartedRattle,
	}); err != nil {
		logger.Log.Warnf("Startup notification delivery failed: %v", err)
	}
	cancelStartup()

	// Create Docker client and log scan manager with the atomic rules store.
	cli := docker.NewClient()
	manager := scanner.NewLogScanManager(ctx, cli)

	// Load the initial rule snapshot before any scanning starts. Failure is
	// fatal here (same fail-fast guarantee as the old managers.Init reloads);
	// later reload failures retain the last good snapshot inside the store.
	if _, err := manager.Rules().Reload(ctx); err != nil {
		logger.Log.Fatalf("Failed to load initial rules snapshot: %v", err)
	}

	// Polling watchers detect table changes and trigger an immediate snapshot
	// reload+reconcile (fallback for lost NOTIFY signals).
	managers.SetRulesChangeHook(manager.KickReload)

	// Cross-process fast path: the API server publishes pg_notify after each
	// rule add/update/delete; this listener wakes the scanner immediately.
	rules.ListenPostgresChanges(ctx, manager.KickReload)

	// Start scanning container logs in the background
	go manager.StartAll()

	// Wait until shutdown signal is received
	<-ctx.Done()

	// Trigger clean shutdown: no new scans/alerts, in-flight scanners finish
	// within the bounded wait, repeated calls are safe.
	logger.Log.Info("🛑 Shutting down Rattle")
	manager.StopAll()
	managers.StopWatchers()

	// Best-effort shutdown notification with a hard deadline so process exit
	// is not blocked by Telegram retries.
	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelShutdown()
	if err := telegram.NotifyContext(shutdownCtx, telegram.Notification{
		Type: telegram.NotificationShutDownRattle,
	}); err != nil {
		logger.Log.Warnf("Shutdown notification delivery failed: %v", err)
	}
}
