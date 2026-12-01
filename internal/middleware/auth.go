package middleware

import (
	"context"
	"net/http"
	"strings"

	"Library-Management-Backend/internal/apperror"
	"Library-Management-Backend/internal/auth"
	"Library-Management-Backend/internal/response"
)

type authCtxKey int

const usernameKey authCtxKey = iota

func UsernameFromContext(ctx context.Context) (string, bool) {
	u, ok := ctx.Value(usernameKey).(string)
	return u, ok
}

// RequireAuth protects mutating endpoints with a Bearer JWT. Read-only
// (GET) endpoints in this API are intentionally left open — the whole
// catalog is meant to be publicly browsable, only writes need the single
// admin identity. A more elaborate multi-role ABAC setup (the Post
// Analyzer Webserver's approach) is deliberately not replicated here —
// this API doesn't have distinct user classes to authorize between.
func RequireAuth(secret string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			token := extractBearerToken(r)
			if token == "" {
				response.Error(w, requestIDFromRequest(r), apperror.Unauthorized("missing bearer token"))
				return
			}
			username, err := auth.ParseToken(secret, token)
			if err != nil {
				response.Error(w, requestIDFromRequest(r), apperror.Unauthorized("invalid or expired token"))
				return
			}
			ctx := context.WithValue(r.Context(), usernameKey, username)
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}

func extractBearerToken(r *http.Request) string {
	h := r.Header.Get("Authorization")
	const prefix = "Bearer "
	if !strings.HasPrefix(h, prefix) {
		return ""
	}
	return strings.TrimPrefix(h, prefix)
}

func requestIDFromRequest(r *http.Request) string {
	id, _ := RequestIDFromContext(r.Context())
	return id
}
