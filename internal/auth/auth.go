// Package auth handles the API's single admin identity: issuing and
// verifying JWTs, and checking a submitted password against a bcrypt
// hash rather than a plain string comparison — even though there's only
// one account, comparing hashes (not the ADMIN_PASSWORD env var
// directly) is what a real multi-user system would do, and costs
// nothing extra here.
package auth

import (
	"errors"
	"fmt"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"golang.org/x/crypto/bcrypt"
)

var (
	ErrInvalidCredentials = errors.New("invalid username or password")
	ErrInvalidToken       = errors.New("invalid or expired token")
)

// Authenticator holds the one configured admin identity. The password is
// hashed once at construction — never compared or stored in plaintext
// after that.
type Authenticator struct {
	username     string
	passwordHash []byte
}

func NewAuthenticator(username, password string) (*Authenticator, error) {
	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if err != nil {
		return nil, fmt.Errorf("hash admin password: %w", err)
	}
	return &Authenticator{username: username, passwordHash: hash}, nil
}

func (a *Authenticator) Authenticate(username, password string) error {
	// Constant-time-ish: always run bcrypt even on a username mismatch,
	// so a wrong username doesn't return measurably faster than a wrong
	// password and leak which one was wrong via timing.
	err := bcrypt.CompareHashAndPassword(a.passwordHash, []byte(password))
	if username != a.username || err != nil {
		return ErrInvalidCredentials
	}
	return nil
}

type Claims struct {
	jwt.RegisteredClaims
	Username string `json:"username"`
}

// IssueToken signs a JWT for username, valid for ttl.
func IssueToken(secret string, ttl time.Duration, username string) (token string, expiresAt time.Time, err error) {
	expiresAt = time.Now().Add(ttl)
	claims := Claims{
		RegisteredClaims: jwt.RegisteredClaims{
			Subject:   username,
			IssuedAt:  jwt.NewNumericDate(time.Now()),
			ExpiresAt: jwt.NewNumericDate(expiresAt),
		},
		Username: username,
	}
	t := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
	signed, err := t.SignedString([]byte(secret))
	if err != nil {
		return "", time.Time{}, fmt.Errorf("sign token: %w", err)
	}
	return signed, expiresAt, nil
}

// ParseToken verifies token's signature and expiry and returns the
// username it was issued for.
func ParseToken(secret, tokenStr string) (string, error) {
	claims := &Claims{}
	token, err := jwt.ParseWithClaims(tokenStr, claims, func(t *jwt.Token) (any, error) {
		if _, ok := t.Method.(*jwt.SigningMethodHMAC); !ok {
			return nil, fmt.Errorf("unexpected signing method: %v", t.Method)
		}
		return []byte(secret), nil
	})
	if err != nil || !token.Valid {
		return "", ErrInvalidToken
	}
	return claims.Username, nil
}
