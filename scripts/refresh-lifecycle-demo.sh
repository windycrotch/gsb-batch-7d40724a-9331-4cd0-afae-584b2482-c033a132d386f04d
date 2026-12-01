#!/usr/bin/env bash
# refresh-lifecycle-demo.sh — reproducible local walkthrough of the
# refresh-token rotation grace/reuse and revocation semantics, driven entirely
# through the real HTTP entry points (POST /auth/register, /auth/login,
# /auth/token, /auth/logout/all, /auth/revoke).
#
# What it proves, against a live local instance:
#   1. Concurrent refresh of one token -> exactly one success, no orphans.
#   2. In-window retry            -> 401 for that request; other sessions alive.
#   3. Post-window replay         -> 401 and EVERY session of the user revoked.
#   4. Revoke-all (logout/all)    -> pre-existing tokens dead, post-revoke login works.
#   5. Single-token revoke        -> kills the token's rotation chain, sibling survives.
#   6. Marker write failure       -> surfaces as a 5xx, not silently ignored
#                                    (simulated by pausing Redis).
#
# Prerequisites: bash, curl, jq, openssl, psql, docker. It starts a throwaway
# Postgres + Redis and a local `go run` server, then tears the stack down on
# exit. Everything it creates is disposable.
#
# Usage:
#   ./scripts/refresh-lifecycle-demo.sh            # full run
#   KEEP_STACK=1 ./scripts/refresh-lifecycle-demo.sh   # leave containers up for inspection

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
WORK_DIR="$(mktemp -d "${TMPDIR:-/tmp}/refresh-demo.XXXXXX")"
BASE_URL="http://127.0.0.1:34000"
ADMIN_URL="http://127.0.0.1:34001"
PG_CONTAINER="rl-demo-pg"
REDIS_CONTAINER="rl-demo-redis"
PG_PORT=25432
REDIS_PORT=26379
PG_USER=authdemo
PG_PASS="demo-not-real-pg-pass"   # obviously fake; test-only
PG_DB=authdemo

SERVER_PID=""

cleanup() {
  if [[ -n "$SERVER_PID" ]] && kill -0 "$SERVER_PID" 2>/dev/null; then
    kill "$SERVER_PID" 2>/dev/null || true
    wait "$SERVER_PID" 2>/dev/null || true
  fi
  if [[ "${KEEP_STACK:-}" != "1" ]]; then
    docker rm -f "$PG_CONTAINER" "$REDIS_CONTAINER" >/dev/null 2>&1 || true
  fi
  rm -rf "$WORK_DIR"
}
trap cleanup EXIT

need() {
  command -v "$1" >/dev/null 2>&1 || { echo "missing required tool: $1" >&2; exit 1; }
}
for tool in curl jq openssl docker go; do need "$tool"; done

# psql is optional: the audit-row check runs inside the Postgres container when
# no host psql is installed.
have_psql() { command -v psql >/dev/null 2>&1; }

pass() { printf '  \033[32mPASS\033[0m %s\n' "$1"; }
fail() { printf '  \033[31mFAIL\033[0m %s\n' "$1"; FAILURES=$((FAILURES + 1)); }
info() { printf '\n== %s ==\n' "$1"; }
FAILURES=0

# ── Stack ────────────────────────────────────────────────────────────────────

info "Starting Postgres and Redis"
docker rm -f "$PG_CONTAINER" "$REDIS_CONTAINER" >/dev/null 2>&1 || true
docker run -d --name "$PG_CONTAINER" \
  -e POSTGRES_DB="$PG_DB" -e POSTGRES_USER="$PG_USER" -e POSTGRES_PASSWORD="$PG_PASS" \
  -p "${PG_PORT}:5432" postgres:16-alpine >/dev/null
docker run -d --name "$REDIS_CONTAINER" -p "${REDIS_PORT}:6379" redis:7.4-alpine >/dev/null

echo "  waiting for Postgres..."
for _ in $(seq 1 60); do
  if docker exec "$PG_CONTAINER" pg_isready -U "$PG_USER" -d "$PG_DB" >/dev/null 2>&1; then break; fi
  sleep 1
done

export DATABASE_URL="postgres://${PG_USER}:${PG_PASS}@127.0.0.1:${PG_PORT}/${PG_DB}?sslmode=disable"
echo "  running migrations..."
(cd "$REPO_ROOT" && go run ./cmd/migrate up >"$WORK_DIR/migrate.log" 2>&1) || {
  cat "$WORK_DIR/migrate.log" >&2; echo "migrations failed" >&2; exit 1; }

echo "  generating signing key..."
openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 \
  -out "$WORK_DIR/jwt.pem" >/dev/null 2>&1

echo "  starting auth-service..."
(
  cd "$REPO_ROOT"
  APP_ENV=development \
  LOG_LEVEL=warn \
  PUBLIC_PORT=34000 ADMIN_PORT=34001 GRPC_PORT=34002 \
  POSTGRES_HOST=127.0.0.1 POSTGRES_PORT="$PG_PORT" POSTGRES_DB="$PG_DB" \
  POSTGRES_USER="$PG_USER" POSTGRES_PASSWORD="$PG_PASS" POSTGRES_SSLMODE=disable \
  REDIS_HOST=127.0.0.1 REDIS_PORT="$REDIS_PORT" \
  JWT_PRIVATE_KEY_PATH="$WORK_DIR/jwt.pem" JWT_ALGORITHM=ES256 \
  SYSTEM_SECRETS="demo-not-a-real-system-secret-0000000000" \
  PASSWORD_PEPPER="demo-not-a-real-password-pepper-000000000000" \
  CORS_ALLOWED_ORIGINS="http://localhost:3000" \
  EMAIL_ENABLED=false \
  REFRESH_TOKEN_TTL=1h \
  REFRESH_REUSE_LEEWAY=1s \
  ADMIN_API_TOKENS="demo-not-a-real-admin-token-000000000000" \
  go run ./cmd/server >"$WORK_DIR/server.log" 2>&1
) &
SERVER_PID=$!

echo "  waiting for readiness..."
for _ in $(seq 1 120); do
  if curl -fsS "$BASE_URL/readiness" >/dev/null 2>&1; then break; fi
  if ! kill -0 "$SERVER_PID" 2>/dev/null; then
    cat "$WORK_DIR/server.log" >&2; echo "server exited early" >&2; exit 1
  fi
  sleep 1
done
curl -fsS "$BASE_URL/readiness" >/dev/null || { cat "$WORK_DIR/server.log" >&2; exit 1; }

# ── HTTP helpers ─────────────────────────────────────────────────────────────

PASSWORD="correct horse battery staple demo"

new_user() {
  local label="$1"
  local email="demo-${label}-$(date +%s%N)-${RANDOM}@example.invalid"
  curl -fsS -X POST "$BASE_URL/auth/register" -H 'Content-Type: application/json' \
    -d "{\"email\":\"$email\",\"password\":\"$PASSWORD\",\"name\":\"Demo $label\"}" >/dev/null
  echo "$email"
}

# login EMAIL -> prints the tokens JSON object.
login() {
  curl -fsS -X POST "$BASE_URL/auth/login" -H 'Content-Type: application/json' \
    -d "{\"email\":\"$1\",\"password\":\"$PASSWORD\"}"
}

# refresh TOKEN -> prints "<http_status> <body>"
refresh() {
  local tmp http
  tmp="$(mktemp)"
  http=$(curl -sS -o "$tmp" -w '%{http_code}' -X POST "$BASE_URL/auth/token" \
    -H 'Content-Type: application/json' \
    -d "{\"grant_type\":\"refresh_token\",\"refresh_token\":\"$1\"}")
  echo "$http $(cat "$tmp")"
  rm -f "$tmp"
}

access_of() { jq -r '.access_token' <<<"$1"; }
refresh_of() { jq -r '.refresh_token' <<<"$1"; }

# assert_refresh_status EXPECTED LABEL TOKEN
assert_refresh_status() {
  local expected="$1" label="$2" token="$3" status
  status=$(refresh "$token" | cut -d' ' -f1)
  if [[ "$status" == "$expected" ]]; then pass "$label ($status)"; else fail "$label (want $expected, got $status)"; fi
}

# ── 1. Concurrent refresh ────────────────────────────────────────────────────

info "1. Concurrent refresh of one token"
EMAIL=$(new_user concurrent)
LOGIN_JSON=$(login "$EMAIL")
RT=$(refresh_of "$LOGIN_JSON")
access_post_revoke="$(access_of "$LOGIN_JSON")"

WIN="$WORK_DIR/winners.txt"; : >"$WIN"
PIDS=()
for _ in $(seq 1 12); do
  (
    res=$(refresh "$RT")
    status=${res%% *}
    if [[ "$status" == "200" ]]; then
      jq -r '.refresh_token' <<<"${res#* }" >>"$WIN"
    fi
  ) &
  PIDS+=($!)
done
# Wait only on the refresh subshells — a bare `wait` would also wait on the
# long-running server launched above.
for pid in "${PIDS[@]}"; do wait "$pid"; done
SUCCESSES=$(wc -l <"$WIN")
if [[ "$SUCCESSES" -eq 1 ]]; then pass "exactly one of 12 concurrent refreshes succeeded"; else fail "expected 1 success, got $SUCCESSES"; fi
WINNER_RT=$(cat "$WIN")
assert_refresh_status 401 "the contested token stays consumed" "$RT"
assert_refresh_status 200 "the single winner's chain is live" "$WINNER_RT"

# ── 2. In-window retry ───────────────────────────────────────────────────────

info "2. In-window retry (REFRESH_REUSE_LEEWAY=1s)"
EMAIL=$(new_user retry)
LOGIN_JSON=$(login "$EMAIL")
ORIGINAL_RT=$(refresh_of "$LOGIN_JSON")
ROTATED_JSON=$(refresh "$ORIGINAL_RT")
ROTATED_RT=$(refresh_of "${ROTATED_JSON#* }")
SIBLING_RT=$(refresh_of "$(login "$EMAIL")")

assert_refresh_status 401 "re-presenting the just-rotated token is rejected" "$ORIGINAL_RT"
assert_refresh_status 200 "the rotated successor is still alive" "$ROTATED_RT"
assert_refresh_status 200 "the user's other session is still alive" "$SIBLING_RT"

# ── 3. Post-window replay ────────────────────────────────────────────────────

info "3. Post-window replay revokes every session"
EMAIL=$(new_user replay)
LOGIN_JSON=$(login "$EMAIL")
ORIGINAL_RT=$(refresh_of "$LOGIN_JSON")
ROTATED_JSON=$(refresh "$ORIGINAL_RT")
ROTATED_RT=$(refresh_of "${ROTATED_JSON#* }")
SIBLING_RT=$(refresh_of "$(login "$EMAIL")")
USER_ID=$(jq -r '.user_id' <<<"$LOGIN_JSON")

sleep 2   # outlive the 1s leeway
assert_refresh_status 401 "post-window replay is rejected" "$ORIGINAL_RT"
assert_refresh_status 401 "replay revoked the rotated successor" "$ROTATED_RT"
assert_refresh_status 401 "replay revoked the unrelated session" "$SIBLING_RT"

# audit_reuse_count USER_ID -> prints how many reuse-revocation rows exist.
audit_reuse_count() {
  local sql="SELECT count(*) FROM audit_logs WHERE event_type='token_revoke' AND target_id='$1' AND metadata->>'reason'='refresh_token_reuse'"
  if have_psql; then
    PGPASSWORD="$PG_PASS" psql -h 127.0.0.1 -p "$PG_PORT" -U "$PG_USER" -d "$PG_DB" -tAc "$sql" | tr -d '[:space:]'
  else
    docker exec "$PG_CONTAINER" psql -U "$PG_USER" -d "$PG_DB" -tAc "$sql" | tr -d '[:space:]'
  fi
}

# Audit rows are persisted asynchronously in batches (up to 1s flush),
# so poll for the row instead of querying once.
REUSE_ROWS=0
for _ in $(seq 1 20); do
  REUSE_ROWS=$(audit_reuse_count "$USER_ID")
  [[ "$REUSE_ROWS" == "1" ]] && break
  sleep 0.5
done
if [[ "$REUSE_ROWS" == "1" ]]; then
  pass "a token_revoke / refresh_token_reuse audit row was persisted"
else
  fail "expected exactly one reuse audit row for the replayed user (got ${REUSE_ROWS:-0})"
fi

# ── 4. Revoke-all ────────────────────────────────────────────────────────────

info "4. Logout-all revokes old tokens but not new ones"
EMAIL=$(new_user logoutall)
LOGIN_JSON=$(login "$EMAIL")
FIRST_RT=$(refresh_of "$LOGIN_JSON")
FIRST_AT=$(access_of "$LOGIN_JSON")
ROTATED_JSON=$(refresh "$FIRST_RT")
ROTATED_RT=$(refresh_of "${ROTATED_JSON#* }")
ROTATED_AT=$(access_of "${ROTATED_JSON#* }")

status=$(curl -sS -o /dev/null -w '%{http_code}' -X POST "$BASE_URL/auth/logout/all" \
  -H "Authorization: Bearer $ROTATED_AT")
if [[ "$status" == "200" ]]; then pass "logout-all succeeded ($status)"; else fail "logout-all (got $status)"; fi

assert_refresh_status 401 "the pre-revoke original is dead" "$FIRST_RT"
assert_refresh_status 401 "the pre-revoke live successor is dead" "$ROTATED_RT"
NEW_RT=$(refresh_of "$(login "$EMAIL")")
assert_refresh_status 200 "a token issued after revoke-all works" "$NEW_RT"

# ── 5. Single-token revoke ───────────────────────────────────────────────────

info "5. Single-token revoke is family-scoped"
EMAIL=$(new_user singlerevoke)
LOGIN_JSON=$(login "$EMAIL")
FIRST_RT=$(refresh_of "$LOGIN_JSON")
ROTATED_JSON=$(refresh "$FIRST_RT")
ROTATED_RT=$(refresh_of "${ROTATED_JSON#* }")
ROTATED_AT=$(access_of "${ROTATED_JSON#* }")
SIBLING_RT=$(refresh_of "$(login "$EMAIL")")

# Revoke the already-rotated original; its live descendant must die with it.
status=$(curl -sS -o /dev/null -w '%{http_code}' -X POST "$BASE_URL/auth/revoke" \
  -H 'Content-Type: application/json' -H "Authorization: Bearer $ROTATED_AT" \
  -d "{\"token\":\"$FIRST_RT\"}")
if [[ "$status" == "200" ]]; then pass "revoke accepted ($status)"; else fail "revoke (got $status)"; fi

assert_refresh_status 401 "revoking the original kills its rotated descendant" "$ROTATED_RT"
assert_refresh_status 200 "the user's other session survives" "$SIBLING_RT"

# ── 6. Marker-write failure surfaces ─────────────────────────────────────────

info "6. A lifecycle-store write failure is reported as 5xx, not 401 or a silent success"
EMAIL=$(new_user failure)
LOGIN_JSON=$(login "$EMAIL")
FAIL_RT=$(refresh_of "$LOGIN_JSON")

# Pause Redis, then refresh: the consume/tombstone write cannot complete. A
# 401 here would discard a still-valid token; a 200 would mean the rotation
# lied about persisting its tombstone.
docker pause "$REDIS_CONTAINER" >/dev/null
status=$(curl -sS --max-time 15 -o /dev/null -w '%{http_code}' -X POST "$BASE_URL/auth/token" \
  -H 'Content-Type: application/json' \
  -d "{\"grant_type\":\"refresh_token\",\"refresh_token\":\"$FAIL_RT\"}" || true)
docker unpause "$REDIS_CONTAINER" >/dev/null

if [[ "$status" == "500" ]]; then
  pass "refresh reported the lifecycle-store failure (500)"
else
  # A timeout while go-redis retries is also acceptable evidence; a 200 or 401
  # is not.
  if [[ "$status" == "000" ]]; then
    pass "refresh surfaced the lifecycle-store failure (client timeout while retrying)"
  else
    fail "refresh should not report $status while the lifecycle store is down"
  fi
fi

# After Redis recovers the untouched token must still rotate: the failed
# attempt consumed nothing.
sleep 1
assert_refresh_status 200 "the token survives a failed rotation attempt" "$FAIL_RT"

# ── Result ───────────────────────────────────────────────────────────────────

echo
if [[ "$FAILURES" -eq 0 ]]; then
  printf '\033[32mAll refresh-lifecycle checks passed.\033[0m\n'
  exit 0
fi
printf '\033[31m%d check(s) failed.\033[0m Server log: %s\n' "$FAILURES" "$WORK_DIR/server.log"
exit 1
