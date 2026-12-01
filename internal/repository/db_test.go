package repository

import (
	"context"
	"testing"
)

func TestOpen_AppliesSchema(t *testing.T) {
	db, err := Open(context.Background(), ":memory:")
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer func() { _ = db.Close() }()

	rows, err := db.Query("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")
	if err != nil {
		t.Fatalf("query sqlite_master failed: %v", err)
	}
	defer func() { _ = rows.Close() }()

	var tables []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatalf("scan failed: %v", err)
		}
		tables = append(tables, name)
	}

	want := map[string]bool{"authors": true, "books": true, "borrowers": true, "loans": true}
	for _, tbl := range tables {
		delete(want, tbl)
	}
	if len(want) != 0 {
		t.Errorf("missing expected tables: %v (got tables: %v)", want, tables)
	}
}

func TestOpen_IdempotentReapply(t *testing.T) {
	db, err := Open(context.Background(), ":memory:")
	if err != nil {
		t.Fatalf("first Open failed: %v", err)
	}
	defer func() { _ = db.Close() }()

	// Re-running the embedded schema against an already-migrated
	// connection must be a safe no-op (every statement is IF NOT EXISTS).
	if _, err := db.Exec(initSchema); err != nil {
		t.Errorf("re-applying schema should be idempotent, got error: %v", err)
	}
}
