package middleware

import (
	"context"
	"net/http"
	"strings"

	"github.com/squall-chua/go-sse-server/internal/auth"
)

type contextKey string

const ClaimsContextKey contextKey = "jwt_claims"

// JWTMiddleware validates the Bearer token in the Authorization header.
func JWTMiddleware(secret string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			authHeader := r.Header.Get("Authorization")
			token := ""

			if authHeader != "" {
				parts := strings.Split(authHeader, " ")
				if len(parts) == 2 && strings.ToLower(parts[0]) == "bearer" {
					token = parts[1]
				}
			}

			// Fallback to query parameter for EventSource compatibility
			if token == "" {
				token = r.URL.Query().Get("token")
			}

			if token == "" {
				http.Error(w, "missing authorization", http.StatusUnauthorized)
				return
			}

			claims, err := auth.ParseClaims(token, secret)
			if err != nil {
				http.Error(w, "invalid token: "+err.Error(), http.StatusUnauthorized)
				return
			}

			ctx := context.WithValue(r.Context(), ClaimsContextKey, claims)
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}

// GetClaims retrieves the JWT claims from the request context.
func GetClaims(ctx context.Context) *auth.SSEClaims {
	if claims, ok := ctx.Value(ClaimsContextKey).(*auth.SSEClaims); ok {
		return claims
	}
	return nil
}
