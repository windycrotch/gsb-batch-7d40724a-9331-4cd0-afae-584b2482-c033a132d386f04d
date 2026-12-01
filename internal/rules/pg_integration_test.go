//go:build integration

// Package rules_test contains optional integration tests that require a real
// PostgreSQL instance. They are excluded from the default `go test ./...` run
// by the `integration` build tag.
//
// Run with a disposable Postgres:
//
//	docker run -d --name rattle-pg-it -e POSTGRES_USER=rattle \
//	  -e POSTGRES_PASSWORD=rattle -e POSTGRES_DB=rattle -p 127.0.0.1:25433:5432 \
//	  postgres:16-alpine
//	RATTLE_TEST_PG_DSN="host=127.0.0.1 port=25433 user=rattle password=rattle dbname=rattle sslmode=disable" \
//	  go test -tags integration ./internal/rules/ -run TestPostgres -v
package rules_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/ilyxenc/rattle/internal/config"
	"github.com/ilyxenc/rattle/internal/database"
	"github.com/ilyxenc/rattle/internal/models"
	"github.com/ilyxenc/rattle/internal/rules"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

func integrationPort() string {
	if p := os.Getenv("RATTLE_TEST_PG_PORT"); p != "" {
		return p
	}
	return "25433"
}

func integrationDSN() string {
	if dsn := os.Getenv("RATTLE_TEST_PG_DSN"); dsn != "" {
		return dsn
	}
	return "host=127.0.0.1 port=" + integrationPort() + " user=rattle password=rattle dbname=rattle sslmode=disable client_encoding=UTF8 TimeZone=UTC"
}

// setupIntegrationDB points the global database.DB at the test Postgres and
// migrates the rule tables. It also populates config.Cfg so database.DSN()
// (used by the pgx LISTEN connection) works.
func setupIntegrationDB(t *testing.T) *gorm.DB {
	t.Helper()

	t.Setenv("POSTGRES_HOST", "127.0.0.1")
	t.Setenv("POSTGRES_PORT", integrationPort())
	t.Setenv("POSTGRES_USER", "rattle")
	t.Setenv("POSTGRES_PASSWORD", "rattle")
	t.Setenv("POSTGRES_DB", "rattle")
	t.Setenv("APP_ENV", "local")
	// config.Load requires these even though the integration test never sends
	// Telegram traffic or initializes the file logger.
	t.Setenv("TELEGRAM_BOT_TOKEN", "integration-test-token")
	t.Setenv("SERVER_PORT", "52101")
	t.Setenv("LOG_LEVEL", "error")
	t.Setenv("CONTAINER_FILTER_MODE", models.Blacklist)
	config.Load()

	dsn := integrationDSN()
	db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{})
	if err != nil {
		t.Fatalf("open postgres: %v", err)
	}
	database.DB = db

	if err := db.AutoMigrate(&models.Mode{}, &models.Container{}, &models.LogExclusion{}, &models.Chat{}, &models.User{}); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	if err := db.Exec("TRUNCATE TABLE modes, containers, log_exclusions RESTART IDENTITY CASCADE").Error; err != nil {
		t.Fatalf("truncate: %v", err)
	}

	// Seed the baseline rule set.
	if err := db.Create(&models.Mode{Value: models.Blacklist}).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&models.Container{Type: models.ContainerName, Value: "evil-box", Mode: models.Blacklist}).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&models.LogExclusion{
		Pattern:   `(?i)\berror\b`,
		MatchType: models.MatchTypeInclude,
		EventType: models.EventTypeError,
	}).Error; err != nil {
		t.Fatal(err)
	}
	return db
}

func TestPostgresDBLoaderLoadsCompleteSnapshot(t *testing.T) {
	setupIntegrationDB(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	store := rules.NewStore(rules.DBLoader, nil, func(err error) {
		t.Logf("reload error handler: %v", err)
	})
	snap, err := store.Reload(ctx)
	if err != nil {
		t.Fatalf("initial DBLoader reload: %v", err)
	}
	if snap.Mode != models.Blacklist {
		t.Fatalf("mode = %q", snap.Mode)
	}
	evil := ci("id", "evil-box-1", "img", nil)
	if !snap.IgnoresContainer(evil) {
		t.Fatal("seeded container rule not present in snapshot")
	}
	if got := snap.DetectEventType("boom ERROR"); got != models.EventTypeError {
		t.Fatalf("log match = %q", got)
	}

	// A later committed rule is picked up by another reload.
	if err := database.DB.Create(&models.Container{
		Type: models.ContainerName, Value: "web-app", Mode: models.Blacklist,
	}).Error; err != nil {
		t.Fatal(err)
	}
	snap2, err := store.Reload(ctx)
	if err != nil {
		t.Fatalf("second reload: %v", err)
	}
	if !snap2.IgnoresContainer(ci("id2", "web-app-2", "", nil)) {
		t.Fatal("newly committed container rule missing after reload")
	}
}

func TestPostgresNotifyBridgeDeliversChangeSignal(t *testing.T) {
	setupIntegrationDB(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	changes := make(chan struct{}, 8)
	store := rules.NewStore(rules.DBLoader, nil, nil)
	if _, err := store.Reload(ctx); err != nil {
		t.Fatalf("initial reload: %v", err)
	}

	// The listener callback mirrors the scanner wiring: kick a reload.
	rules.ListenPostgresChanges(ctx, func() {
		select {
		case changes <- struct{}{}:
		default:
		}
		_, _ = store.Reload(ctx)
	})

	// Give the dedicated pgx connection time to connect and LISTEN.
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		// Trigger and wait for a notification; retry until the listener is up.
		if err := database.DB.Exec("SELECT pg_notify($1, $2)", rules.ChangeChannel, "containers").Error; err != nil {
			t.Fatalf("pg_notify exec: %v", err)
		}
		select {
		case <-changes:
			goto notified
		case <-time.After(500 * time.Millisecond):
		}
	}
	t.Fatal("did not receive Postgres NOTIFY within timeout")

notified:
	// Commit a new rule and publish through the same helper the HTTP handlers
	// use; the listener must reload the store to include it.
	if err := database.DB.Create(&models.Container{
		Type: models.ContainerName, Value: "notify-app", Mode: models.Blacklist,
	}).Error; err != nil {
		t.Fatal(err)
	}
	rules.PublishChange(context.Background(), "containers")

	deadline = time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if store.Current() != nil && store.Current().IgnoresContainer(ci("nid", "notify-app-x", "", nil)) {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("store did not reload the rule committed alongside the NOTIFY")
}
