package protomux

import (
	"context"

	jwtlib "github.com/golang-jwt/jwt/v5"
)

// ctxClaimsKey private key type for context storage (kept for Ctx.JWTClaims())
type ctxClaimsKey struct{}

// ContextWithJWTClaims returns a new context with claims stored.
func ContextWithJWTClaims(ctx context.Context, claims jwtlib.MapClaims) context.Context {
	return context.WithValue(ctx, ctxClaimsKey{}, claims)
}

// JWTClaimsFromContext retrieves JWT claims and ok flag.
func JWTClaimsFromContext(ctx context.Context) (jwtlib.MapClaims, bool) {
	v, ok := ctx.Value(ctxClaimsKey{}).(jwtlib.MapClaims)
	return v, ok
}
