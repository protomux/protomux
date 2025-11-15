package jwt

import (
	"context"
	"errors"
	"net/http"
	"strings"

	jwtlib "github.com/golang-jwt/jwt/v5"
	root "github.com/protomux/protomux"
)

// New validates a Bearer token using HS* secret and attaches claims.
// This middleware is OPTIONAL - it allows connections without tokens,
// but validates and attaches claims when a token is present.
// Use RegisterWithAuth to enforce authentication on specific handlers.
func New(secret []byte) func(r *http.Request) (context.Context, error) {
	return func(r *http.Request) (context.Context, error) {
		if len(secret) == 0 {
			return nil, errors.New("jwt secret not configured")
		}
		h := r.Header.Get("Authorization")
		if h == "" {
			// No auth header - allow connection but no claims
			return context.Background(), nil
		}
		parts := strings.SplitN(h, " ", 2)
		if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") {
			return nil, errors.New("invalid auth header")
		}
		claims := jwtlib.MapClaims{}
		tok, err := jwtlib.ParseWithClaims(parts[1], claims, func(t *jwtlib.Token) (any, error) { return secret, nil })
		if err != nil || !tok.Valid {
			return nil, errors.New("invalid token")
		}
		return root.ContextWithJWTClaims(context.Background(), claims), nil
	}
}
