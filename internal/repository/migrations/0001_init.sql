-- Initial schema. Applied idempotently at startup (see internal/repository/db.go) —
-- every statement is IF NOT EXISTS, so re-running it against an already-migrated
-- database is always a safe no-op.

CREATE TABLE IF NOT EXISTS authors (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    name       TEXT NOT NULL,
    bio        TEXT NOT NULL DEFAULT '',
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS books (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    isbn             TEXT NOT NULL DEFAULT '',
    title            TEXT NOT NULL,
    author_id        INTEGER NOT NULL REFERENCES authors (id) ON DELETE RESTRICT,
    genre            TEXT NOT NULL DEFAULT '',
    published_year   INTEGER NOT NULL DEFAULT 0,
    total_copies     INTEGER NOT NULL DEFAULT 1 CHECK (total_copies >= 0),
    available_copies INTEGER NOT NULL DEFAULT 1 CHECK (available_copies >= 0 AND available_copies <= total_copies),
    created_at       DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at       DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_books_author_id ON books (author_id);
CREATE UNIQUE INDEX IF NOT EXISTS idx_books_isbn ON books (isbn) WHERE isbn <> '';

CREATE TABLE IF NOT EXISTS borrowers (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    name            TEXT NOT NULL,
    email           TEXT NOT NULL,
    phone           TEXT NOT NULL DEFAULT '',
    membership_date DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    created_at      DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at      DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_borrowers_email ON borrowers (email);

CREATE TABLE IF NOT EXISTS loans (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    book_id     INTEGER NOT NULL REFERENCES books (id) ON DELETE RESTRICT,
    borrower_id INTEGER NOT NULL REFERENCES borrowers (id) ON DELETE RESTRICT,
    borrowed_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    due_at      DATETIME NOT NULL,
    returned_at DATETIME,
    created_at  DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_loans_book_id ON loans (book_id);
CREATE INDEX IF NOT EXISTS idx_loans_borrower_id ON loans (borrower_id);
-- Speeds up "find the active loan for this book" (returned_at IS NULL),
-- the hottest query on the borrow/return path.
CREATE INDEX IF NOT EXISTS idx_loans_active ON loans (book_id, returned_at);

-- Idempotency ledger for the borrow/return endpoints. A client may send an
-- Idempotency-Key (or a requestId body field); the first request with that
-- (operation, key) pair performs the work and records its outcome here, and
-- every later submission with the same pair is answered from this row
-- instead of being applied a second time. The primary key is the
-- uniqueness guard: two writers can never both create a record for the
-- same logical request, so at most one of them can change the loan ledger.
CREATE TABLE IF NOT EXISTS idempotency_keys (
    operation     TEXT NOT NULL,
    key           TEXT NOT NULL,
    fingerprint   TEXT NOT NULL, -- hash of the request arguments, rejects key reuse for a different request
    outcome       TEXT NOT NULL CHECK (outcome IN ('pending', 'success', 'failure')),
    loan_id       INTEGER,       -- set for successful borrow/return; replayed verbatim
    error_code    TEXT,          -- set for a recorded failure, so a retry gets the same result
    error_message TEXT,
    created_at    DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (operation, key)
);
