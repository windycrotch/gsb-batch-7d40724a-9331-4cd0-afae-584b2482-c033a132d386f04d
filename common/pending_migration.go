package common

import (
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"
)

const (
	MigrationTypeChannel  = "channel"
	MigrationTypeCashShop = "cashshop"
	defaultMigrationTTL   = 30 * time.Second
)

var ErrPendingMigrationIPMismatch = errors.New("pending migration ip mismatch")

type PendingMigration struct {
	ID              int64
	AccountID       int32
	CharacterID     int32
	WorldID         byte
	DestinationType string
	DestinationID   int
	ClientIP        string
	Nonce           string
	CreatedAt       int64
	ExpiresAt       int64
	ConsumedAt      int64
}

func CleanupExpiredPendingMigrations() {
	if DB == nil {
		return
	}

	now := time.Now().UnixMilli()
	if _, err := DB.Exec("DELETE FROM pending_migrations WHERE expiresAt < ? OR (consumedAt > 0 AND consumedAt < ?)", now, now-int64((5*time.Minute)/time.Millisecond)); err != nil {
		log.Printf("cleanup pending migrations failed: %v", err)
	}
}

func CreatePendingMigration(accountID, characterID int32, worldID byte, destinationType string, destinationID int, clientIP string, ttl time.Duration) (*PendingMigration, error) {
	if DB == nil {
		return nil, errors.New("database unavailable")
	}
	if ttl <= 0 {
		ttl = defaultMigrationTTL
	}

	nonce, err := randomHex(16)
	if err != nil {
		return nil, err
	}

	now := time.Now().UnixMilli()
	expiresAt := now + ttl.Milliseconds()
	clientIP = strings.TrimSpace(clientIP)

	if _, err := DB.Exec("DELETE FROM pending_migrations WHERE accountID=? OR characterID=?", accountID, characterID); err != nil {
		return nil, err
	}

	res, err := DB.Exec(`INSERT INTO pending_migrations
		(accountID, characterID, worldID, destinationType, destinationID, clientIP, nonce, createdAt, expiresAt, consumedAt)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 0)`,
		accountID, characterID, worldID, destinationType, destinationID, clientIP, nonce, now, expiresAt)
	if err != nil {
		return nil, err
	}

	id, _ := res.LastInsertId()
	return &PendingMigration{
		ID:              id,
		AccountID:       accountID,
		CharacterID:     characterID,
		WorldID:         worldID,
		DestinationType: destinationType,
		DestinationID:   destinationID,
		ClientIP:        clientIP,
		Nonce:           nonce,
		CreatedAt:       now,
		ExpiresAt:       expiresAt,
	}, nil
}

func ConsumePendingMigration(characterID int32, destinationType string, destinationID int, clientIP string) (*PendingMigration, error) {
	if DB == nil {
		return nil, errors.New("database unavailable")
	}

	tx, err := DB.Begin()
	if err != nil {
		return nil, err
	}
	defer func() {
		if tx != nil {
			_ = tx.Rollback()
		}
	}()

	now := time.Now().UnixMilli()
	var row PendingMigration
	err = tx.QueryRow(`SELECT id, accountID, characterID, worldID, destinationType, destinationID, clientIP, nonce, createdAt, expiresAt, consumedAt
		FROM pending_migrations
		WHERE characterID=? AND destinationType=? AND destinationID=? AND consumedAt=0 AND expiresAt>=?
		ORDER BY createdAt DESC LIMIT 1 FOR UPDATE`, characterID, destinationType, destinationID, now).
		Scan(&row.ID, &row.AccountID, &row.CharacterID, &row.WorldID, &row.DestinationType, &row.DestinationID, &row.ClientIP, &row.Nonce, &row.CreatedAt, &row.ExpiresAt, &row.ConsumedAt)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, err
		}
		return nil, err
	}

	clientIP = strings.TrimSpace(clientIP)
	if row.ClientIP != "" && clientIP != "" && !strings.EqualFold(row.ClientIP, clientIP) {
		return nil, ErrPendingMigrationIPMismatch
	}

	res, err := tx.Exec("UPDATE pending_migrations SET consumedAt=? WHERE id=? AND consumedAt=0", now, row.ID)
	if err != nil {
		return nil, err
	}
	if affected, _ := res.RowsAffected(); affected != 1 {
		return nil, fmt.Errorf("pending migration %d already consumed", row.ID)
	}

	if err := tx.Commit(); err != nil {
		return nil, err
	}
	tx = nil
	row.ConsumedAt = now
	return &row, nil
}

func DeletePendingMigrationsForAccount(accountID int32) {
	if DB == nil || accountID <= 0 {
		return
	}
	if _, err := DB.Exec("DELETE FROM pending_migrations WHERE accountID=?", accountID); err != nil {
		log.Printf("delete pending migrations for account %d failed: %v", accountID, err)
	}
}

func DeletePendingMigrationForCharacter(characterID int32) {
	if DB == nil || characterID <= 0 {
		return
	}
	if _, err := DB.Exec("DELETE FROM pending_migrations WHERE characterID=?", characterID); err != nil {
		log.Printf("delete pending migration for character %d failed: %v", characterID, err)
	}
}

// HasActivePendingMigration reports whether a character still has an
// unconsumed, unexpired migration. A disconnect while this is true is a genuine
// in-flight migration (the client may still reach the destination); once it is
// false, an aborted migration must be torn down like any unexpected disconnect.
func HasActivePendingMigration(characterID int32) (bool, error) {
	if DB == nil || characterID <= 0 {
		return false, nil
	}
	now := time.Now().UnixMilli()
	var count int
	if err := DB.QueryRow(
		"SELECT COUNT(*) FROM pending_migrations WHERE characterID=? AND consumedAt=0 AND expiresAt>=?",
		characterID, now,
	).Scan(&count); err != nil {
		return false, err
	}
	return count > 0, nil
}

// CharactersWithStuckMigrations returns character IDs whose migration was
// initiated (migrationID is still set, or the cash-shop flag is on) but whose
// pending migration row is missing or has expired. A healthy channel-resident
// player has migrationID=-1 and no migration row, so they are never selected;
// only genuinely unfinished handovers are. The caller finishes them with a full
// (offline) teardown so the character cannot stay stranded forever.
func CharactersWithStuckMigrations(limit int) ([]int32, error) {
	if DB == nil {
		return nil, errors.New("database unavailable")
	}
	if limit <= 0 {
		limit = 100
	}
	now := time.Now().UnixMilli()
	rows, err := DB.Query(`
		SELECT c.ID
		FROM characters c
		WHERE (c.migrationID <> -1 OR c.inCashShop = 1)
		  AND NOT EXISTS (
			SELECT 1 FROM pending_migrations pm
			WHERE pm.characterID = c.ID AND pm.consumedAt = 0 AND pm.expiresAt >= ?
		  )
		LIMIT ?`, now, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var ids []int32
	for rows.Next() {
		var id int32
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

// ReconcileAccountLoginState decides whether an account is genuinely active
// when a login attempt finds isLogedIn=1. It returns active=true while any
// character is still placed on a channel/cash shop, while a migration is in
// flight, or while a durable session teardown has not converged. Only when all
// three are clear does it clear the stale login flag.
func ReconcileAccountLoginState(accountID int32) (bool, error) {
	return ReconcileAccountLoginStateWithExecutor(accountID, DefaultSessionTerminationExecutor)
}

// ReconcileAccountLoginStateWithExecutor is the testable form of
// ReconcileAccountLoginState; callers normally use the default executor.
func ReconcileAccountLoginStateWithExecutor(accountID int32, termExec SessionTerminationExecutor) (bool, error) {
	if DB == nil || accountID <= 0 {
		return false, nil
	}

	now := time.Now().UnixMilli()
	var activeCharacters int
	if err := DB.QueryRow("SELECT COUNT(*) FROM characters WHERE accountID=? AND (channelID != -1 OR inCashShop = 1)", accountID).Scan(&activeCharacters); err != nil {
		return false, err
	}

	var activeMigrations int
	if err := DB.QueryRow("SELECT COUNT(*) FROM pending_migrations WHERE accountID=? AND consumedAt=0 AND expiresAt>=?", accountID, now).Scan(&activeMigrations); err != nil {
		return false, err
	}

	// An unfinished teardown owns the account: the previous session's effects
	// have not all landed, so a new login must wait rather than risk two channels
	// holding the character. The recovery sweep (or the terminating process
	// retrying) clears the row once convergence completes.
	pendingTermination, err := AccountHasPendingTermination(termExec, accountID)
	if err != nil {
		return false, err
	}

	if activeCharacters > 0 || activeMigrations > 0 || pendingTermination {
		return true, nil
	}

	if _, err := DB.Exec("UPDATE accounts SET isLogedIn=0 WHERE accountID=?", accountID); err != nil {
		return false, err
	}
	if _, err := DB.Exec("UPDATE characters SET migrationID=-1, inCashShop=0 WHERE accountID=?", accountID); err != nil {
		return false, err
	}
	DeletePendingMigrationsForAccount(accountID)
	return false, nil
}

func randomHex(size int) (string, error) {
	buf := make([]byte, size)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf), nil
}
