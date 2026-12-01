package rules

import (
	"context"
	"time"

	"github.com/ilyxenc/rattle/internal/database"
	"github.com/ilyxenc/rattle/internal/logger"
	"github.com/jackc/pgx/v5"
)

// ChangeChannel is the PostgreSQL NOTIFY channel used to fan rule changes out
// to scanner processes in other containers.
const ChangeChannel = "rattle_rules_changed"

// PublishChange signals that rule table `table` was just committed.
//
// It performs two best-effort notifications:
//   - a PostgreSQL pg_notify on ChangeChannel for scanner processes running
//     in other containers (the production server/scanner topology);
//   - an in-process ChangeBus signal for co-located subscribers and tests.
//
// The HTTP write has already committed at this point; a signalling failure
// is logged but never turns a successful rule edit into an error. The 15s
// polling watcher remains as a fallback that converges even if a notification
// is lost.
func PublishChange(ctx context.Context, table string) {
	if database.DB != nil {
		if err := database.DB.WithContext(ctx).
			Exec("SELECT pg_notify($1, $2)", ChangeChannel, table).Error; err != nil {
			logger.Log.Warnf("Failed to publish rules change notification for %s: %v", table, err)
		}
	}
	defaultBus.Publish()
}

// ListenPostgresChanges opens a dedicated pgx connection, LISTENs on
// ChangeChannel and invokes onChange for every notification. It reconnects
// with exponential backoff until ctx is cancelled. It is intended to be
// started once from the scanner process; it returns immediately and runs the
// listener in a background goroutine.
func ListenPostgresChanges(ctx context.Context, onChange func()) {
	go runPostgresListener(ctx, onChange)
}

func runPostgresListener(ctx context.Context, onChange func()) {
	dsn := database.DSN()
	backoff := time.Second
	maxBackoff := 30 * time.Second

	for {
		if ctx.Err() != nil {
			return
		}

		conn, err := pgx.Connect(ctx, dsn)
		if err != nil {
			logger.Log.Warnf("Rules-change listener connect failed: %v (retrying in %s)", err, backoff)
			if !sleepWithContext(ctx, backoff) {
				return
			}
			backoff *= 2
			if backoff > maxBackoff {
				backoff = maxBackoff
			}
			continue
		}

		if _, err := conn.Exec(ctx, "LISTEN "+ChangeChannel); err != nil {
			logger.Log.Warnf("LISTEN %s failed: %v", ChangeChannel, err)
			_ = conn.Close(context.Background())
			if !sleepWithContext(ctx, backoff) {
				return
			}
			continue
		}

		logger.Log.Infof("Subscribed to PostgreSQL rule-change channel %q", ChangeChannel)
		backoff = time.Second

		for {
			notification, err := conn.WaitForNotification(ctx)
			if err != nil {
				if ctx.Err() != nil {
					_ = conn.Close(context.Background())
					return
				}
				logger.Log.Warnf("Rules-change listener ended: %v (reconnecting)", err)
				_ = conn.Close(context.Background())
				break
			}
			logger.Log.Debugf("Received rule-change notification: %s", notification.Payload)
			if onChange != nil {
				func() {
					defer func() {
						if r := recover(); r != nil {
							logger.Log.Errorf("Rule-change handler panicked: %v", r)
						}
					}()
					onChange()
				}()
			}
		}

		if !sleepWithContext(ctx, backoff) {
			return
		}
		backoff *= 2
		if backoff > maxBackoff {
			backoff = maxBackoff
		}
	}
}

// sleepWithContext waits for d or until ctx is done. It returns false when
// the context was cancelled.
func sleepWithContext(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
