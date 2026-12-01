# Recoverable Session Teardown

This document explains how a character's session is closed so that the three
places that track "is this account online?" always agree, and how to verify the
behaviour locally.

## The three stores that must converge

When a character is in the world the truth is spread across:

1. **Account login flag** — `accounts.isLogedIn` (the login gate).
2. **Character placement** — `characters.channelID` (`-1` when not on a
   channel) plus `characters.inCashShop` / `migrationID`.
3. **World online roster** — the world server's in-memory roster, updated by
   the internal `ChannelPlayerConnect` / `ChannePlayerDisconnect` packets and
   mirrored to other channels (buddies, guild, party, messenger).

A teardown is only correct once all three have reached the same conclusion.

## The three end-of-session paths

| Path | World offline broadcast? | Channel slot cleared? | Account logged out? |
|------|--------------------------|-----------------------|---------------------|
| Normal logout / network drop | Yes, exactly once | Yes | Yes |
| Channel change / cash-shop migration | **No** | **No** (handover) | **No** |
| Migration that never completes | Yes, exactly once | Yes | Yes |

### Expected migration (channel change, enter/leave cash shop)

The old connection is marked `migrating` and a `pending_migrations` row with a
nonce and TTL is written. When that connection drops, the channel does **not**
broadcast offline, clear `channelID`, or clear `isLogedIn`. The destination
consumes the migration and then sends its own connect notification, so the world
sees a move rather than a leave/rejoin.

If the client never reaches the destination, the migration expires. Two safety
nets finish it:

- the channel's `recoverOrphanedMigrations` scan (characters still placed but
  with no live migration), and
- the login-side reconciliation, which treats an expired migration as inactive.

### Unexpected disconnect (network drop, normal logout, crash)

These run through the durable pipeline backed by the `session_terminations`
table.

## The durable pipeline

`common/session_termination.go` owns the state machine. One row per character
(`UNIQUE(characterID)`) records progress with three timestamp columns, one per
required effect:

- `notifiedAt` — world offline broadcast applied,
- `channelClearedAt` — `channelID`/`migrationID`/`inCashShop` cleared,
- `loggedOutAt` — `accounts.isLogedIn` cleared.

Properties:

- **Exactly once.** A step runs only while its timestamp is zero and stamps the
  timestamp on success, so re-triggering a disconnect never double-broadcasts or
  double-writes.
- **Retryable.** Each step retries (with backoff) up to a fixed budget. The
  attempt count and last error are recorded on the row.
- **Residual state, never silent loss.** If every retry fails the row is kept.
  It is the durable marker the next login flow recognises. A 30-second recovery
  sweeper in every server process resumes stale rows, so a crash mid-write or a
  database outage self-heals once the database is reachable again.
- **No world link is not fatal.** When the world connection is down the
  broadcast is treated as satisfied; the database still converges and the world
  rebuilds its roster from `channelID` when the channel reconnects
  (`handleNewChannelOK`).
- **Convergence deletes the row.** Once all three timestamps are set the row is
  removed, so a healthy teardown leaves no residue and the login gate reopens.

## Login gate while teardown is unfinished

`ReconcileAccountLoginState` (used by the login request when `isLogedIn=1`) now
also checks for an unfinished `session_terminations` row via
`AccountHasPendingTermination`. While teardown work is outstanding the account
is treated as active and the login is rejected with `AlreadyOnline`. This
prevents two channels ever holding the same character: a new login cannot start
until the previous session has fully converged (or its migration has expired).

## Preserved semantics

- The mnet connection cleanup (`conn.Cleanup()`), metric decrement, field
  player removal, door/wedding/event hooks, and the dispatch-queue ownership
  model are unchanged. All new cross-store work runs outside the dispatch loop
  and only touches the database and the existing world packet.
- The `pending_migrations` nonce/TTL/IP-validation flow is unchanged.

## Database setup

Apply the migration (also present in the canonical `sql/maplestory.sql`):

```bash
mysql -u<user> -p maplestory < sql/2026-12-02_add_session_terminations.sql
```

## Local verification

### Automated (no MySQL required)

The state machine is tested against an in-memory executor:

```bash
go test ./common/ -run "Termination|Recover|Gate|Broadcaster" -v
go test ./...
```

The tests cover:

- all three effects applied once and the row deleted on success;
- resuming a partially completed row never replays a finished effect;
- transient failures are retried internally and still converge;
- persistent failures leave a residual row with attempt/error metadata;
- the login gate blocks on an unfinished row and reopens after convergence;
- a recovery sweep finishes a previously failed row without re-broadcasting;
- a missing world link (`nil` broadcaster) still converges the database state.

### Manual end-to-end (dev mode)

```powershell
.\Valhalla.exe -type dev -config config_dev.toml
```

1. **Network drop.** Log in, enter the game, then kill the client process
   (or block the connection). Confirm in MySQL that after teardown:

   ```sql
   SELECT isLogedIn FROM accounts WHERE accountID=<id>;             -- 0
   SELECT channelID, migrationID, inCashShop FROM characters
     WHERE ID=<char>;                                                 -- -1, -1, 0
   SELECT * FROM session_terminations WHERE characterID=<char>;      -- empty (converged)
   ```

   Other online clients see one offline buddy/guild update, never two.

2. **Channel change.** Use the in-game channel change. While the client is
   reconnecting there must be **no** `ChannePlayerDisconnect` on the world and
   `isLogedIn` stays `1`. On arrival the new channel sends the connect
   notification. No `session_terminations` row is created for the migration.

3. **Login rejected during teardown.** Re-attempt the same login immediately
   after killing the client; until the row converges (or migration TTL expires)
   the server replies `AlreadyOnline` (result code `0x07`).

4. **Failure leaves a recoverable residue.** Point the server at a MySQL
   instance you can stop, kill the client during the outage, and confirm a
   `session_terminations` row remains with non-zero `attempts` and a `lastError`.
   Restore the database; the 30-second sweeper completes the row (it disappears)
   without sending a duplicate offline broadcast.

5. **Orphaned migration.** Create a channel-change migration but prevent the
   client from reaching the destination (e.g. stop the target channel). After
   the migration TTL the channel's orphan scan reclassifies it as an unexpected
   disconnect and converges all three stores.
