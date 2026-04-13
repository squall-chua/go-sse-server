package auth

import (
	"fmt"

	"github.com/golang-jwt/jwt/v5"
)

// SSEClaims represents the claims extracted from the JWT token.
type SSEClaims struct {
	jwt.RegisteredClaims
	Groups []string `json:"groups"`
}

// ParseClaims validates the JWT token and extracts the claims.
func ParseClaims(tokenString, secret string) (*SSEClaims, error) {
	token, err := jwt.ParseWithClaims(tokenString, &SSEClaims{}, func(token *jwt.Token) (interface{}, error) {
		// Validate signing method
		if _, ok := token.Method.(*jwt.SigningMethodHMAC); !ok {
			return nil, fmt.Errorf("unexpected signing method: %v", token.Header["alg"])
		}
		return []byte(secret), nil
	})

	if err != nil {
		return nil, err
	}

	if claims, ok := token.Claims.(*SSEClaims); ok && token.Valid {
		return claims, nil
	}

	return nil, fmt.Errorf("invalid token")
}
