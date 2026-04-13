package auth

import (
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/assert"
)

func TestParseClaims(t *testing.T) {
	secret := "test-secret"
	
	t.Run("valid token", func(t *testing.T) {
		claims := &SSEClaims{
			RegisteredClaims: jwt.RegisteredClaims{
				Subject:   "user123",
				ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Hour)),
			},
			Groups: []string{"group1", "group2"},
		}
		token := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
		tokenString, _ := token.SignedString([]byte(secret))

		parsed, err := ParseClaims(tokenString, secret)
		assert.NoError(t, err)
		assert.Equal(t, "user123", parsed.Subject)
		assert.Equal(t, []string{"group1", "group2"}, parsed.Groups)
	})

	t.Run("expired token", func(t *testing.T) {
		claims := &SSEClaims{
			RegisteredClaims: jwt.RegisteredClaims{
				Subject:   "user123",
				ExpiresAt: jwt.NewNumericDate(time.Now().Add(-time.Hour)),
			},
		}
		token := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
		tokenString, _ := token.SignedString([]byte(secret))

		_, err := ParseClaims(tokenString, secret)
		assert.Error(t, err)
	})

	t.Run("wrong secret", func(t *testing.T) {
		claims := &SSEClaims{
			RegisteredClaims: jwt.RegisteredClaims{
				Subject: "user123",
			},
		}
		token := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
		tokenString, _ := token.SignedString([]byte(secret))

		_, err := ParseClaims(tokenString, "wrong-secret")
		assert.Error(t, err)
	})
}
