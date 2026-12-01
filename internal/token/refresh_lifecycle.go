package token

import (
	"context"
	"crypto/hmac"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"

	"github.com/qf-studio/auth-service/internal/audit"
	"github.com/qf-studio/auth-service/internal/domain"
	"github.com/qf-studio/auth-service/internal/storage"
)

// Refresh-token lifecycle state in Redis.
//
// Redis is the authoritative store for refresh tokens: `rt_sig:<key>` holds
// the live record and is consumed atomically on rotation. Four more keys make
// revocation and rotation safe:
//
//   - `rt_gen:<subject>`: a monotonically increasing generation counter. Every
//     refresh record carries the generation it was issued under
//     (`g` in the record JSON). Revoking all of a subject's refresh tokens
//     increments the counter, so every record carrying an older generation is
//     invalid — in O(1) and without a per-user index. A record issued after the
//     increment carries the new generation and stays valid. Compared with the
//     timestamp epoch this replaces, a counter cannot tie: two events in the
//     same clock tick (Windows clock resolution is ~0.5ms) are still ordered.
//     TTL = refresh TTL, after which every older record has expired anyway.
//   - `rt_fam_revoked:<family>`: marks a refresh-token family (a token and every
//     token rotated from it) revoked, ending that chain without touching the
//     subject's other sessions. TTL = refresh TTL.
//   - `rt_used:<key>`: written atomically with the record's consumption when it
//     is rotated. Presenting a rotated token again (outside a short leeway for
//     client retries) revokes every refresh token of that subject, so a copied
//     token cannot keep a parallel chain alive next to the legitimate client.
//     The tombstone records the subject, the family, the rotation time and the
//     generation the token was issued under, so a replay after an explicit
//     revoke-all or family revoke is classified as "revoked", not as a copy.
//
// The generation counter, record issuance, record consumption and revoke-all
// are single Lua scripts so concurrent refreshes and revocations linearize:
// exactly one request can consume a record, and a record is never written under
// a generation that a concurrent revoke-all already invalidated.
const (
	refreshGenerationKeyPrefix = "rt_gen:"
	refreshUsedKeyPrefix       = "rt_used:"

	refreshFamilyRevokedKeyPrefix = "rt_fam_revoked:"

	// refreshReuseLeeway is how long after rotation a second presentation of
	// the same refresh token is treated as a benign client retry (rejected,
	// without revoking the subject's other tokens).
	refreshReuseLeeway = 5 * time.Second

	// refreshGenPlaceholder is the value a freshly marshaled record/tombstone
	// carries where the issuing Lua script splices in the subject's current
	// generation (`null` keeps json.Marshal from ever producing that literal
	// on its own and has no Lua pattern metacharacters).
	refreshGenPlaceholder = `"g":null`
)

// Refresh-token lifecycle sentinels. They are deliberately distinct from
// infrastructure failures so callers can answer 401 (the token is not usable)
// versus 500 (the lifecycle store failed and the caller may retry).
var (
	// errRefreshReused marks a rotated refresh token presented again, inside or
	// outside the leeway. Outside the leeway the subject's tokens were also
	// revoked before this is returned.
	errRefreshReused = errors.New("refresh token already used")
	// errRefreshRevoked marks a refresh token invalidated by a generation
	// (revoke-all) or family revocation.
	errRefreshRevoked = errors.New("refresh token revoked")
	// errRefreshUnknown marks a refresh token that has no live record and no
	// rotation tombstone (unknown, expired, or never issued).
	errRefreshUnknown = errors.New("refresh token not found or expired")
)

// refreshDenied reports whether err is a token rejection (HTTP 401) rather than
// an infrastructure failure (HTTP 500).
func refreshDenied(err error) bool {
	return errors.Is(err, errRefreshReused) ||
		errors.Is(err, errRefreshRevoked) ||
		errors.Is(err, errRefreshUnknown)
}

// issueRefreshRecordScript atomically reads the subject's current generation
// and stores the new refresh record stamped with it. Because the read and the
// write are one script, a revoke-all that lands between them either invalidates
// this record (if it ordered first) or leaves it stamped with the new
// generation (if it ordered second) — never a live token issued under a
// generation that was already revoked.
//
// KEYS[1] = rt_sig:<key>, KEYS[2] = rt_gen:<subject>
// ARGV[1] = record JSON with "g":null placeholder, ARGV[2] = TTL in ms.
var issueRefreshRecordScript = redis.NewScript(`
local g = redis.call('GET', KEYS[2])
local gen = 0
if g then
  gen = tonumber(g)
  if not gen then return redis.error_reply('refresh generation is not a number') end
end
local body = string.gsub(ARGV[1], '"g":null', '"g":' .. gen, 1)
redis.call('SET', KEYS[1], body, 'PX', ARGV[2])
return gen
`)

// consumeRefreshRecordScript atomically removes the live record and writes the
// rotation tombstone, after verifying that the record has not been invalidated
// by a concurrent revoke-all (generation bump) or a family revocation. The
// tombstone is written before the record is deleted, so a script failure
// mid-way leaves the record consumable on retry instead of consuming it
// without a tombstone.
//
// KEYS[1] = rt_sig:<key>, KEYS[2] = rt_gen:<subject>,
// KEYS[3] = rt_used:<key>, KEYS[4] = optional rt_fam_revoked:<family>
// ARGV[1] = tombstone JSON with "g":null placeholder, ARGV[2] = TTL in ms.
// Returns "ok", "revoked", or nil (record absent).
var consumeRefreshRecordScript = redis.NewScript(`
local rec = redis.call('GET', KEYS[1])
if not rec then return nil end

local g = redis.call('GET', KEYS[2])
local gen = 0
if g then
  gen = tonumber(g)
  if not gen then return redis.error_reply('refresh generation is not a number') end
end
local recGen = 0
local m = string.match(rec, '"g":([0-9]+)')
if m then recGen = tonumber(m) end
if recGen < gen then
  redis.call('DEL', KEYS[1])
  return 'revoked'
end

if KEYS[4] and redis.call('EXISTS', KEYS[4]) == 1 then
  redis.call('DEL', KEYS[1])
  return 'revoked'
end

local tomb = string.gsub(ARGV[1], '"g":null', '"g":' .. gen, 1)
redis.call('SET', KEYS[3], tomb, 'PX', ARGV[2])
redis.call('DEL', KEYS[1])
return 'ok'
`)

// revokeAllScript increments the subject's generation and bounds the counter's
// lifetime in one step. INCR is atomic, so concurrent revoke-alls can only
// over-invalidate (never under-invalidate), and every in-flight record write
// linearizes against it.
//
// KEYS[1] = rt_gen:<subject>, ARGV[1] = TTL in ms.
var revokeAllScript = redis.NewScript(`
local gen = redis.call('INCR', KEYS[1])
redis.call('PEXPIRE', KEYS[1], ARGV[1])
return gen
`)

// usedRefreshRecord is the value of an `rt_used:<key>` tombstone.
type usedRefreshRecord struct {
	Subject  string `json:"sub"`
	UsedAt   int64  `json:"used_at"`
	FamilyID string `json:"fid,omitempty"`
	// Gen is the generation the token was issued under, compared against the
	// subject's current generation when a replay is seen after the leeway.
	Gen int64 `json:"g,omitempty"`
}

// encodeTombstone marshals rec with the generation left as a placeholder for
// the consume script to splice in.
func encodeTombstone(rec usedRefreshRecord) (string, error) {
	rec.Gen = 0 // omitted by json.Marshal (omitempty), replaced in Lua
	raw, err := json.Marshal(rec)
	if err != nil {
		return "", fmt.Errorf("encode refresh tombstone: %w", err)
	}
	body := string(raw)
	return body[:len(body)-1] + "," + refreshGenPlaceholder + "}", nil
}

// encodeIssuedRecord marshals a refresh record with the generation left as a
// placeholder for the issue script to splice in.
func encodeIssuedRecord(data refreshTokenData) (string, error) {
	raw, err := json.Marshal(data)
	if err != nil {
		return "", fmt.Errorf("encode refresh token data: %w", err)
	}
	body := string(raw)
	return body[:len(body)-1] + "," + refreshGenPlaceholder + "}", nil
}

// refreshGeneration returns the subject's current revocation generation (0
// when the subject has never revoked all of its tokens).
func (s *Service) refreshGeneration(ctx context.Context, subject string) (int64, error) {
	raw, err := s.redis.Get(ctx, refreshGenerationKeyPrefix+subject).Result()
	if errors.Is(err, redis.Nil) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("lookup refresh generation: %w", err)
	}
	gen, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("parse refresh generation: %w", err)
	}
	return gen, nil
}

// RevokeAllRefreshTokens invalidates every refresh token issued to subject up
// to now, leaving tokens issued afterwards usable. Used by logout-all, password
// reset/change, email change/revert, and refresh-token reuse. The generation
// bump is atomic; a write failure is returned so the caller can retry rather
// than silently leaving old sessions live.
func (s *Service) RevokeAllRefreshTokens(ctx context.Context, subject string) error {
	if subject == "" {
		return fmt.Errorf("revoke all refresh tokens: empty subject")
	}
	ttlMs := s.cfg.RefreshTokenTTL.Milliseconds()
	if ttlMs <= 0 {
		return fmt.Errorf("revoke all refresh tokens: invalid refresh TTL %s", s.cfg.RefreshTokenTTL)
	}
	if err := revokeAllScript.Run(ctx, s.redis, []string{refreshGenerationKeyPrefix + subject}, ttlMs).Err(); err != nil {
		return fmt.Errorf("revoke all refresh tokens: %w", err)
	}
	return nil
}

// RevokeRefreshFamily invalidates every refresh token of one family, rotated
// successors included, and leaves the subject's other families untouched. The
// marker lives for the refresh-token TTL, after which every member has
// expired anyway.
func (s *Service) RevokeRefreshFamily(ctx context.Context, familyID string) error {
	if familyID == "" {
		return fmt.Errorf("revoke refresh family: empty family id")
	}
	if err := s.redis.Set(ctx, refreshFamilyRevokedKeyPrefix+familyID, "1", s.cfg.RefreshTokenTTL).Err(); err != nil {
		return fmt.Errorf("revoke refresh family: %w", err)
	}
	return nil
}

// refreshKeyFromToken verifies the HMAC of rawToken against every system
// secret (newest first, for rotation) and returns the encoded key part.
func (s *Service) refreshKeyFromToken(rawToken string) (string, error) {
	token := strings.TrimPrefix(rawToken, refreshTokenPrefix)

	parts := strings.SplitN(token, ".", 2)
	if len(parts) != 2 {
		return "", fmt.Errorf("malformed refresh token")
	}
	keyEncoded, sigEncoded := parts[0], parts[1]

	keyMaterial, err := base64.RawURLEncoding.DecodeString(keyEncoded)
	if err != nil {
		return "", fmt.Errorf("decode refresh key: %w", err)
	}
	sigBytes, err := base64.RawURLEncoding.DecodeString(sigEncoded)
	if err != nil {
		return "", fmt.Errorf("decode refresh signature: %w", err)
	}

	for _, secret := range s.cfg.SystemSecrets {
		if hmac.Equal(sigBytes, hmacSign(keyMaterial, secret)) {
			return keyEncoded, nil
		}
	}
	return "", fmt.Errorf("invalid refresh token signature")
}

// decodeRefreshRecord parses an `rt_sig:<key>` value. Records written before
// the generation counter hold the bare subject string; they carry generation 0
// and are invalidated by the first revoke-all, as intended.
func decodeRefreshRecord(raw string) refreshTokenData {
	var data refreshTokenData
	if err := json.Unmarshal([]byte(raw), &data); err != nil || data.Subject == "" {
		return refreshTokenData{Subject: raw}
	}
	return data
}

// lookupRefreshToken verifies rawToken and returns its live record without
// consuming it. A missing record is checked against the rotation tombstone and
// the subject's revocation state; a live record is checked against the subject's
// generation and its family marker.
func (s *Service) lookupRefreshToken(ctx context.Context, rawToken string) (string, refreshTokenData, error) {
	keyEncoded, err := s.refreshKeyFromToken(rawToken)
	if err != nil {
		return "", refreshTokenData{}, errRefreshUnknown
	}

	raw, err := s.redis.Get(ctx, refreshKeyPrefix+keyEncoded).Result()
	if errors.Is(err, redis.Nil) {
		return "", refreshTokenData{}, s.checkRefreshReuse(ctx, keyEncoded)
	}
	if err != nil {
		return "", refreshTokenData{}, fmt.Errorf("lookup refresh token: %w", err)
	}

	data := decodeRefreshRecord(raw)

	gen, err := s.refreshGeneration(ctx, data.Subject)
	if err != nil {
		return "", refreshTokenData{}, err
	}
	if data.Gen < gen {
		// Revoked by a revoke-all; drop the record so it is not checked again.
		_ = s.redis.Del(ctx, refreshKeyPrefix+keyEncoded).Err()
		return "", refreshTokenData{}, errRefreshRevoked
	}

	if data.FamilyID != "" {
		n, err := s.redis.Exists(ctx, refreshFamilyRevokedKeyPrefix+data.FamilyID).Result()
		if err != nil {
			return "", refreshTokenData{}, fmt.Errorf("lookup refresh family: %w", err)
		}
		if n > 0 {
			_ = s.redis.Del(ctx, refreshKeyPrefix+keyEncoded).Err()
			return "", refreshTokenData{}, errRefreshRevoked
		}
	}
	return keyEncoded, data, nil
}

// checkRefreshReuse classifies a refresh token whose live record is gone by
// reading its rotation tombstone. A replay inside the leeway is a client retry
// and only fails; a replay after the leeway is a copied token and revokes every
// refresh token of the subject (with an audit event) before failing. A replay
// of a token that was invalidated by an explicit revoke-all or family revoke is
// reported as revoked, so an operator- or client-initiated revocation is never
// escalated into a mass revocation.
//
// Two concurrent post-leeway replays of the same copied token may each bump the
// generation (INCR is monotonic), revoking the user twice. That only
// over-invalidates an already-compromised chain, so it is harmless; a
// read-then-write here would instead risk under-invalidating.
func (s *Service) checkRefreshReuse(ctx context.Context, keyEncoded string) error {
	raw, err := s.redis.Get(ctx, refreshUsedKeyPrefix+keyEncoded).Result()
	if errors.Is(err, redis.Nil) {
		return errRefreshUnknown
	}
	if err != nil {
		return fmt.Errorf("lookup used refresh token: %w", err)
	}

	var used usedRefreshRecord
	if err := json.Unmarshal([]byte(raw), &used); err != nil || used.Subject == "" {
		// An unreadable tombstone still proves the token was consumed; treating
		// it as a reuse failure is the conservative reading.
		return errRefreshReused
	}

	if used.FamilyID != "" {
		n, err := s.redis.Exists(ctx, refreshFamilyRevokedKeyPrefix+used.FamilyID).Result()
		if err != nil {
			return fmt.Errorf("lookup refresh family: %w", err)
		}
		if n > 0 {
			return errRefreshRevoked
		}
	}

	gen, err := s.refreshGeneration(ctx, used.Subject)
	if err != nil {
		return err
	}
	if gen > used.Gen {
		// Revoked by a revoke-all after the rotation; not a copy.
		return errRefreshRevoked
	}

	if time.Since(time.Unix(0, used.UsedAt)) <= s.reuseLeeway {
		return errRefreshReused
	}

	if err := s.RevokeAllRefreshTokens(ctx, used.Subject); err != nil {
		// Do not report the token as handled when the revocation did not stick:
		// the caller gets 500 and can retry, and the copied token is not
		// silently left alive next to a freshly revoked user.
		return fmt.Errorf("revoke all after refresh reuse: %w", err)
	}
	s.audit.LogEvent(ctx, audit.Event{
		Type:     audit.EventTokenRevoke,
		ActorID:  used.Subject,
		TargetID: used.Subject,
		Metadata: map[string]string{
			"reason":     "refresh_token_reuse",
			"token_type": "refresh",
			"family_id":  used.FamilyID,
		},
	})
	s.logger.Warn("rotated refresh token presented again after leeway; revoked all refresh tokens for subject",
		zap.String("subject", used.Subject),
		zap.String("family_id", used.FamilyID))
	return errRefreshReused
}

// refreshConsumeResult is the outcome of attempting to consume a live record.
type refreshConsumeResult int

const (
	refreshConsumeFailed refreshConsumeResult = iota
	refreshConsumed
	refreshConsumeAbsent
	refreshConsumeRevoked
)

// consumeRefreshToken atomically removes the live record for keyEncoded and
// leaves a rotation tombstone. The script re-checks the subject's generation
// and the family marker inside the same critical section as the delete, so a
// concurrent revoke-all or family revoke cannot be raced by a refresh.
func (s *Service) consumeRefreshToken(ctx context.Context, keyEncoded, subject, familyID string) (refreshConsumeResult, error) {
	ttlMs := s.cfg.RefreshTokenTTL.Milliseconds()
	if ttlMs <= 0 {
		return refreshConsumeFailed, fmt.Errorf("consume refresh token: invalid refresh TTL %s", s.cfg.RefreshTokenTTL)
	}

	tombstone, err := encodeTombstone(usedRefreshRecord{
		Subject:  subject,
		UsedAt:   time.Now().UnixNano(),
		FamilyID: familyID,
	})
	if err != nil {
		return refreshConsumeFailed, err
	}

	keys := []string{
		refreshKeyPrefix + keyEncoded,
		refreshGenerationKeyPrefix + subject,
		refreshUsedKeyPrefix + keyEncoded,
	}
	if familyID != "" {
		keys = append(keys, refreshFamilyRevokedKeyPrefix+familyID)
	}

	res, err := consumeRefreshRecordScript.Run(ctx, s.redis, keys, tombstone, ttlMs).Text()
	if errors.Is(err, redis.Nil) {
		return refreshConsumeAbsent, nil
	}
	if err != nil {
		return refreshConsumeFailed, fmt.Errorf("consume refresh token: %w", err)
	}

	switch res {
	case "ok":
		return refreshConsumed, nil
	case "revoked":
		return refreshConsumeRevoked, nil
	default:
		return refreshConsumeFailed, fmt.Errorf("consume refresh token: unexpected script result %q", res)
	}
}

// revokeRefreshToken invalidates a single refresh token (RFC 7009 revocation
// and logout). Revoking one token also revokes its rotation family, so a
// successor rotated from the revoked token dies with it, while the subject's
// other families/sessions keep working. An unknown or malformed token is not an
// error (RFC 7009). A failed revocation-marker write is returned so the caller
// can retry.
func (s *Service) revokeRefreshToken(ctx context.Context, rawToken string) error {
	keyEncoded, err := s.refreshKeyFromToken(rawToken)
	if err != nil {
		s.logger.Debug("revoke: not a valid refresh token, ignoring", zap.Error(err))
		return nil
	}

	recKey := refreshKeyPrefix + keyEncoded
	familyID := ""

	raw, err := s.redis.Get(ctx, recKey).Result()
	switch {
	case err == nil:
		familyID = decodeRefreshRecord(raw).FamilyID
	case errors.Is(err, redis.Nil):
		// Already rotated (or already revoked): the tombstone knows the family.
		rawTomb, tombErr := s.redis.Get(ctx, refreshUsedKeyPrefix+keyEncoded).Result()
		if tombErr != nil && !errors.Is(tombErr, redis.Nil) {
			return fmt.Errorf("revoke refresh token: %w", tombErr)
		}
		if tombErr == nil {
			var used usedRefreshRecord
			if json.Unmarshal([]byte(rawTomb), &used) == nil {
				familyID = used.FamilyID
			}
		}
	default:
		return fmt.Errorf("revoke refresh token: %w", err)
	}

	if familyID != "" {
		if err := s.RevokeRefreshFamily(ctx, familyID); err != nil {
			return err
		}
	}
	if err := s.redis.Del(ctx, recKey).Err(); err != nil {
		return fmt.Errorf("revoke refresh token: %w", err)
	}

	if s.refreshTokens != nil {
		if sig, ok := domain.RefreshTokenSignature(rawToken); ok {
			tenantID := domain.TenantIDFromContext(ctx)
			if err := s.refreshTokens.Revoke(ctx, tenantID, sig); err != nil && !errors.Is(err, storage.ErrNotFound) {
				s.logger.Warn("failed to revoke refresh token signature in db", zap.Error(err))
			}
		}
	}

	s.audit.LogEvent(ctx, audit.Event{
		Type:     audit.EventTokenRevoke,
		Metadata: map[string]string{"token_type": "refresh"},
	})
	return nil
}

// RevokingRefreshTokenRepository wraps the Postgres refresh-token repository
// so that RevokeAllForUser also invalidates the subject's refresh tokens in
// Redis, where refresh validity is decided. Callers that revoke all of a
// user's sessions (logout-all, password reset, email change/revert, admin)
// get both effects through the repository they already use.
type RevokingRefreshTokenRepository struct {
	storage.RefreshTokenRepository
	tokens *Service
}

// WrapRefreshTokenRepository returns repo wrapped by RevokingRefreshTokenRepository.
func (s *Service) WrapRefreshTokenRepository(repo storage.RefreshTokenRepository) *RevokingRefreshTokenRepository {
	return &RevokingRefreshTokenRepository{RefreshTokenRepository: repo, tokens: s}
}

// RevokeAllForUser invalidates the user's refresh tokens in Redis, then marks
// the Postgres rows revoked. The Redis step decides validity, so its failure
// is returned even if Postgres would succeed.
func (r *RevokingRefreshTokenRepository) RevokeAllForUser(ctx context.Context, tenantID uuid.UUID, userID string) error {
	if err := r.tokens.RevokeAllRefreshTokens(ctx, userID); err != nil {
		return err
	}
	return r.RefreshTokenRepository.RevokeAllForUser(ctx, tenantID, userID)
}
