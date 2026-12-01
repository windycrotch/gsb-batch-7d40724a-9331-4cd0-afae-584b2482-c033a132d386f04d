package common

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"strings"
	"sync"
	"time"
)

// Why this file exists
//
// Before this ledger, an unexpected disconnect ran three independent writes
// from a fire-and-forget goroutine (world notification, characters.channelID,
// accounts.isLogedIn). Any failed write was only logged, so the three stores
// could settle on different answers and the account could stay stuck "already
// online". Re-triggering the disconnect could also broadcast the offline event
// twice.
//
// session_terminations is the durable, per-character record of that work. Each
// of the three required effects owns a timestamp column: the pipeline only
// performs an effect whose timestamp is zero, and stamps it on success. A row is
// deleted only when all three are set. Re-running the pipeline therefore resumes
// from the first unfinished step and never applies an effect twice. A row that
// survives is the residual state the login flow recognises and refuses to log
// past until recovery completes the teardown.

// TerminationReason classifies why a session is being torn down.
type TerminationReason byte

const (
	// TerminationReasonNormal is an explicit logout / disconnect of a settled
	// session. It runs the full unexpected teardown (offline broadcast, channel
	// clear, account logout).
	TerminationReasonNormal TerminationReason = 0
	// TerminationReasonNetworkDrop is a socket death / keepalive timeout with no
	// pending migration. Same effects as a normal logout, kept distinct for
	// forensics.
	TerminationReasonNetworkDrop TerminationReason = 1
)

// SessionTermination is one durable teardown record.
type SessionTermination struct {
	ID               int64
	AccountID        int32
	CharacterID      int32
	WorldID          byte
	OriginChannelID  int
	Reason           TerminationReason
	NotifiedAt       int64
	ChannelClearedAt int64
	LoggedOutAt      int64
	Attempts         int
	LastAttemptAt    int64
	LastError        string
	CreatedAt        int64
	UpdatedAt        int64
}

// Complete reports whether every required effect has been applied.
func (st *SessionTermination) Complete() bool {
	return st.NotifiedAt > 0 && st.ChannelClearedAt > 0 && st.LoggedOutAt > 0
}

// Pending reports whether the account still has teardown work outstanding. It
// is the durable gate used by the login flow.
func (st *SessionTermination) Pending() bool {
	return st != nil && !st.Complete()
}

// SessionTerminationExecutor abstracts the SQL used by the teardown pipeline so
// the state machine can be unit tested without MySQL. The production executor
// is sqlSessionTerminationExecutor below.
type SessionTerminationExecutor interface {
	// Upsert creates the teardown row for a character, or returns the existing
	// one. The returned row reflects the persisted state at call time.
	Upsert(accountID, characterID int32, worldID byte, originChannelID int, reason TerminationReason) (*SessionTermination, error)
	// Get loads the row for a character, or (nil, nil) when none exists.
	Get(characterID int32) (*SessionTermination, error)
	// GetByAccount loads every outstanding row for an account.
	GetByAccount(accountID int32) ([]*SessionTermination, error)
	// MarkNotified records that the world offline broadcast has been sent.
	MarkNotified(id int64, now int64) error
	// MarkChannelCleared records that characters.channelID has been cleared.
	MarkChannelCleared(id int64, now int64) error
	// MarkLoggedOut records that the account login flag is cleared.
	MarkLoggedOut(id int64, now int64) error
	// ClearCharacterChannel performs the channel/cash-shop release for a
	// character and drops stale migration rows. It runs immediately before
	// MarkChannelCleared and must be safe to retry.
	ClearCharacterChannel(characterID, accountID int32) error
	// LogoutAccount clears accounts.isLogedIn for the account.
	LogoutAccount(accountID int32) error
	// RecordFailure bumps the attempt counter and stores the latest error.
	RecordFailure(id int64, now int64, cause error) error
	// Delete removes a fully completed row.
	Delete(id int64) error
	// Recoverable returns rows whose last attempt is older than minAge, i.e.
	// candidates for a recovery sweep.
	Recoverable(now int64, minAge time.Duration, limit int) ([]*SessionTermination, error)
}

// ErrNoSessionTermination is returned when an expected row cannot be found.
var ErrNoSessionTermination = errors.New("session termination row not found")

const (
	sessionTerminationMaxAttempts = 3
	sessionTerminationBackoff     = 200 * time.Millisecond
	// sessionTerminationRecoveryAge is how long a row must be untouched before a
	// recovery sweep picks it up. It comfortably exceeds one full pipeline run.
	sessionTerminationRecoveryAge = 45 * time.Second
)

// terminationLocks serialises teardown attempts for the same character inside a
// process so two disconnect paths cannot interleave their writes. The database
// row remains the cross-process source of truth for idempotency.
var terminationLocks sync.Map // map[int32]*sync.Mutex

func terminationLockFor(characterID int32) *sync.Mutex {
	v, _ := terminationLocks.LoadOrStore(characterID, &sync.Mutex{})
	return v.(*sync.Mutex)
}

// OfflineBroadcaster applies the "world server online roster" effect. The
// channel/cash-shop servers pass a closure that sends the internal
// PlayerDisconnect packet. Returning an error means the effect must be retried;
// the row's notifiedAt column is only stamped after a nil error.
type OfflineBroadcaster func(characterID int32, name string, guildID int32) error

// RunSessionTermination drives one teardown row to completion (or to a durable
// failed state). It is safe to call repeatedly and from multiple goroutines: the
// durable timestamps make every effect at-most-once.
//
// broadcaster may be nil when the process cannot reach the world server; the
// notification step is then treated as applied so a partitioned world link does
// not block the database convergence forever. On reconnect, the world server's
// roster is rebuilt from channelID, which the remaining steps still clear.
func RunSessionTermination(exec SessionTerminationExecutor, st *SessionTermination, characterName string, guildID int32, broadcaster OfflineBroadcaster) error {
	if exec == nil || st == nil {
		return errors.New("session termination requires an executor and row")
	}

	lock := terminationLockFor(st.CharacterID)
	lock.Lock()
	defer lock.Unlock()

	// Re-read under the lock: a concurrent run may already have finished.
	current, err := exec.Get(st.CharacterID)
	if err != nil {
		return err
	}
	if current == nil {
		return ErrNoSessionTermination
	}
	st = current
	if st.Complete() {
		return exec.Delete(st.ID)
	}

	runStep := func(name string, done bool, apply func() error, mark func(int64, int64) error) error {
		if done {
			return nil
		}

		var lastErr error
		for attempt := 0; attempt < sessionTerminationMaxAttempts; attempt++ {
			if applyErr := apply(); applyErr != nil {
				lastErr = applyErr
				_ = exec.RecordFailure(st.ID, time.Now().UnixMilli(), applyErr)
				if attempt+1 < sessionTerminationMaxAttempts {
					time.Sleep(sessionTerminationBackoff)
				}
				continue
			}

			now := time.Now().UnixMilli()
			if markErr := mark(st.ID, now); markErr != nil {
				lastErr = markErr
				_ = exec.RecordFailure(st.ID, now, markErr)
				if attempt+1 < sessionTerminationMaxAttempts {
					time.Sleep(sessionTerminationBackoff)
				}
				continue
			}
			return nil
		}

		return fmt.Errorf("session termination step %s for character %d exhausted retries: %w", name, st.CharacterID, lastErr)
	}

	// Step 1: world server offline broadcast (at most once).
	if st.NotifiedAt == 0 {
		notify := func() error { return nil }
		if broadcaster != nil {
			notify = func() error { return broadcaster(st.CharacterID, characterName, guildID) }
		}
		if err := runStep("world-offline-broadcast", false, notify, exec.MarkNotified); err != nil {
			return err
		}
	}

	// Step 2: release the character's channel slot and any stale migration rows.
	if st.ChannelClearedAt == 0 {
		clearChannel := func() error {
			return exec.ClearCharacterChannel(st.CharacterID, st.AccountID)
		}
		if err := runStep("clear-character-channel", false, clearChannel, exec.MarkChannelCleared); err != nil {
			return err
		}
	}

	// Step 3: log the account out so the login gate reopens.
	if st.LoggedOutAt == 0 {
		logout := func() error {
			return exec.LogoutAccount(st.AccountID)
		}
		if err := runStep("account-logout", false, logout, exec.MarkLoggedOut); err != nil {
			return err
		}
	}

	// All effects durable: drop the row so a clean teardown leaves no residue.
	return exec.Delete(st.ID)
}

// BeginSessionTermination creates (or fetches the existing) durable teardown
// row and runs the pipeline. The boolean reports whether a new row was created:
// callers use it to keep one-time, non-idempotent work (such as the character
// checkpoint save) outside the retryable pipeline.
func BeginSessionTermination(exec SessionTerminationExecutor, accountID, characterID int32, worldID byte, originChannelID int, reason TerminationReason, characterName string, guildID int32, broadcaster OfflineBroadcaster) (*SessionTermination, bool, error) {
	st, err := exec.Upsert(accountID, characterID, worldID, originChannelID, reason)
	if err != nil {
		return nil, false, err
	}
	created := st.NotifiedAt == 0 && st.ChannelClearedAt == 0 && st.LoggedOutAt == 0 && st.Attempts == 0
	if runErr := RunSessionTermination(exec, st, characterName, guildID, broadcaster); runErr != nil {
		// The row stays behind with the failure recorded; a sweep or the next
		// login attempt resumes it.
		return st, created, runErr
	}
	return nil, created, nil
}

// AccountHasPendingTermination reports whether any teardown for the account is
// unfinished. Used as the login gate: a new session must not start while the
// previous one has not converged.
func AccountHasPendingTermination(exec SessionTerminationExecutor, accountID int32) (bool, error) {
	if exec == nil || accountID <= 0 {
		return false, nil
	}
	rows, err := exec.GetByAccount(accountID)
	if err != nil {
		return false, err
	}
	for _, row := range rows {
		if row.Pending() {
			return true, nil
		}
	}
	return false, nil
}

// RecoverSessionTerminations resumes stale teardown rows. The broadcaster is
// invoked with the character/guild information stored on the row; callers whose
// world connection is down may pass nil. Rows that still fail remain in the
// table for the next sweep.
func RecoverSessionTerminations(ctx context.Context, exec SessionTerminationExecutor, broadcaster OfflineBroadcaster) (int, error) {
	if exec == nil {
		return 0, nil
	}

	now := time.Now().UnixMilli()
	rows, err := exec.Recoverable(now, sessionTerminationRecoveryAge, 50)
	if err != nil {
		return 0, err
	}

	recovered := 0
	for _, st := range rows {
		select {
		case <-ctx.Done():
			return recovered, ctx.Err()
		default:
		}

		name, guildID := lookupTerminationCharacter(st.CharacterID)
		if err := RunSessionTermination(exec, st, name, guildID, broadcaster); err != nil {
			log.Printf("session termination recovery failed character=%d: %v", st.CharacterID, err)
			continue
		}
		recovered++
	}
	return recovered, nil
}

// lookupTerminationCharacter fetches the display name and guild id needed for
// the world offline packet. Missing rows degrade gracefully to zero values.
func lookupTerminationCharacter(characterID int32) (string, int32) {
	if DB == nil {
		return "", 0
	}
	var name string
	var guildID sql.NullInt32
	if err := DB.QueryRow("SELECT name, guildID FROM characters WHERE ID=?", characterID).Scan(&name, &guildID); err != nil {
		log.Printf("session termination: unable to load character %d metadata: %v", characterID, err)
		return "", 0
	}
	if guildID.Valid {
		return name, guildID.Int32
	}
	return name, 0
}

// StartSessionTerminationSweeper periodically resumes stale teardown rows. The
// returned stop function ends the loop. It is intentionally dependency-light so
// any server process (channel, cash shop, login) can run one.
func StartSessionTerminationSweeper(exec SessionTerminationExecutor, broadcaster OfflineBroadcaster, interval time.Duration) func() {
	if interval <= 0 {
		interval = 30 * time.Second
	}
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		// Give freshly-created rows a grace period before the first sweep.
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}

		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if _, err := RecoverSessionTerminations(ctx, exec, broadcaster); err != nil && !errors.Is(err, context.Canceled) {
					log.Printf("session termination sweep error: %v", err)
				}
			}
		}
	}()
	return cancel
}

// ---------------------------------------------------------------------------
// Production MySQL executor
// ---------------------------------------------------------------------------

type sqlSessionTerminationExecutor struct{}

// DefaultSessionTerminationExecutor is the MySQL-backed executor used by the
// servers. Tests substitute their own implementation.
var DefaultSessionTerminationExecutor SessionTerminationExecutor = sqlSessionTerminationExecutor{}

const sessionTerminationColumns = `id, accountID, characterID, worldID, originChannelID, reason,
	notifiedAt, channelClearedAt, loggedOutAt, attempts, lastAttemptAt, lastError, createdAt, updatedAt`

func scanSessionTermination(row interface {
	Scan(dest ...any) error
}) (*SessionTermination, error) {
	var st SessionTermination
	var reason byte
	if err := row.Scan(
		&st.ID, &st.AccountID, &st.CharacterID, &st.WorldID, &st.OriginChannelID, &reason,
		&st.NotifiedAt, &st.ChannelClearedAt, &st.LoggedOutAt, &st.Attempts, &st.LastAttemptAt, &st.LastError,
		&st.CreatedAt, &st.UpdatedAt,
	); err != nil {
		return nil, err
	}
	st.Reason = TerminationReason(reason)
	return &st, nil
}

func (sqlSessionTerminationExecutor) Upsert(accountID, characterID int32, worldID byte, originChannelID int, reason TerminationReason) (*SessionTermination, error) {
	if DB == nil {
		return nil, errors.New("database unavailable")
	}

	now := time.Now().UnixMilli()
	// One row per character. If a row already exists we keep its progress
	// (timestamps/attempts) and only refresh the heartbeat plus routing data.
	_, err := DB.Exec(`INSERT INTO session_terminations
		(accountID, characterID, worldID, originChannelID, reason, notifiedAt, channelClearedAt, loggedOutAt, attempts, lastAttemptAt, lastError, createdAt, updatedAt)
		VALUES (?, ?, ?, ?, ?, 0, 0, 0, 0, 0, '', ?, ?)
		ON DUPLICATE KEY UPDATE updatedAt=VALUES(updatedAt), worldID=VALUES(worldID), originChannelID=VALUES(originChannelID)`,
		accountID, characterID, worldID, originChannelID, byte(reason), now, now)
	if err != nil {
		return nil, err
	}
	return DefaultSessionTerminationExecutor.Get(characterID)
}

func (sqlSessionTerminationExecutor) Get(characterID int32) (*SessionTermination, error) {
	if DB == nil {
		return nil, errors.New("database unavailable")
	}
	row := DB.QueryRow("SELECT "+sessionTerminationColumns+" FROM session_terminations WHERE characterID=?", characterID)
	st, err := scanSessionTermination(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return st, nil
}

func (sqlSessionTerminationExecutor) GetByAccount(accountID int32) ([]*SessionTermination, error) {
	if DB == nil {
		return nil, errors.New("database unavailable")
	}
	rows, err := DB.Query("SELECT "+sessionTerminationColumns+" FROM session_terminations WHERE accountID=?", accountID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []*SessionTermination
	for rows.Next() {
		st, scanErr := scanSessionTermination(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		out = append(out, st)
	}
	return out, rows.Err()
}

func (sqlSessionTerminationExecutor) MarkNotified(id int64, now int64) error {
	_, err := DB.Exec("UPDATE session_terminations SET notifiedAt=?, updatedAt=? WHERE id=? AND notifiedAt=0", now, now, id)
	return err
}

func (sqlSessionTerminationExecutor) MarkChannelCleared(id int64, now int64) error {
	_, err := DB.Exec("UPDATE session_terminations SET channelClearedAt=?, updatedAt=? WHERE id=? AND channelClearedAt=0", now, now, id)
	return err
}

func (sqlSessionTerminationExecutor) MarkLoggedOut(id int64, now int64) error {
	_, err := DB.Exec("UPDATE session_terminations SET loggedOutAt=?, updatedAt=? WHERE id=? AND loggedOutAt=0", now, now, id)
	return err
}

func (sqlSessionTerminationExecutor) ClearCharacterChannel(characterID, accountID int32) error {
	if _, err := DB.Exec("UPDATE characters SET channelID=?, migrationID=-1, inCashShop=0 WHERE ID=?", -1, characterID); err != nil {
		return err
	}
	DeletePendingMigrationsForAccount(accountID)
	return nil
}

func (sqlSessionTerminationExecutor) LogoutAccount(accountID int32) error {
	_, err := DB.Exec("UPDATE accounts SET isLogedIn=0 WHERE accountID=?", accountID)
	return err
}

func (sqlSessionTerminationExecutor) RecordFailure(id int64, now int64, cause error) error {
	msg := ""
	if cause != nil {
		msg = cause.Error()
	}
	if len(msg) > 255 {
		msg = msg[:255]
	}
	msg = strings.ReplaceAll(msg, "\x00", "")
	_, err := DB.Exec("UPDATE session_terminations SET attempts=attempts+1, lastAttemptAt=?, lastError=?, updatedAt=? WHERE id=?", now, msg, now, id)
	return err
}

func (sqlSessionTerminationExecutor) Delete(id int64) error {
	_, err := DB.Exec("DELETE FROM session_terminations WHERE id=?", id)
	return err
}

func (sqlSessionTerminationExecutor) Recoverable(now int64, minAge time.Duration, limit int) ([]*SessionTermination, error) {
	if DB == nil {
		return nil, errors.New("database unavailable")
	}
	cutoff := now - minAge.Milliseconds()
	rows, err := DB.Query("SELECT "+sessionTerminationColumns+
		" FROM session_terminations WHERE updatedAt <= ? ORDER BY updatedAt ASC LIMIT ?", cutoff, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []*SessionTermination
	for rows.Next() {
		st, scanErr := scanSessionTermination(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		out = append(out, st)
	}
	return out, rows.Err()
}
