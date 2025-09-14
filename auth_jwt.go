package protomux

import (
	"context"
	"errors"
	"net/http"
	"strings"

	jwt "github.com/golang-jwt/jwt/v5"
)

// (legacy validator types removed; use JWTAuth upgrade middleware)

// ctxClaimsKey private key type for context storage
type ctxClaimsKey struct{}

// ContextWithJWTClaims returns a new context with claims stored.
func ContextWithJWTClaims(ctx context.Context, claims jwt.MapClaims) context.Context {
	return context.WithValue(ctx, ctxClaimsKey{}, claims)
}

// JWTClaimsFromContext retrieves JWT claims and ok flag.
func JWTClaimsFromContext(ctx context.Context) (jwt.MapClaims, bool) {
	v, ok := ctx.Value(ctxClaimsKey{}).(jwt.MapClaims)
	return v, ok
}

// JWTAuth returns an UpgradeMiddleware that validates a Bearer token using the provided HS* secret.
// On success it stores the jwt.MapClaims in the connection base context via ContextWithJWTClaims.
func JWTAuth(secret []byte) UpgradeMiddleware {
	return func(r *http.Request) (context.Context, error) {
		if len(secret) == 0 {
			return nil, errors.New("jwt secret not configured")
		}
		h := r.Header.Get("Authorization")
		if h == "" {
			return nil, errors.New("missing auth header")
		}
		parts := strings.SplitN(h, " ", 2)
		if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") {
			return nil, errors.New("invalid auth header")
		}
		claims := jwt.MapClaims{}
		tok, err := jwt.ParseWithClaims(parts[1], claims, func(t *jwt.Token) (any, error) { return secret, nil })
		if err != nil || !tok.Valid {
			return nil, errors.New("invalid token")
		}
		return ContextWithJWTClaims(context.Background(), claims), nil
	}
}

// (gRPC interceptor removed after gRPC support was dropped)
