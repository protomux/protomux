package protomux

import (
	"context"

	jwtlib "github.com/golang-jwt/jwt/v5"
)

// ctxClaimsKey private key type for context storage (kept for Ctx.JWTClaims())
type ctxClaimsKey struct{}

// ContextWithJWTClaims returns a new context with JWT claims stored.
// This is typically called by JWT authentication middleware after validating a token,
// making the claims available to downstream handlers via JWTClaimsFromContext.
func ContextWithJWTClaims(ctx context.Context, claims jwtlib.MapClaims) context.Context {
	return context.WithValue(ctx, ctxClaimsKey{}, claims)
}

// JWTClaimsFromContext retrieves JWT claims from the context.
// Returns the claims and true if present, or nil and false if not found.
// This is used by handlers to access authenticated user information.
func JWTClaimsFromContext(ctx context.Context) (jwtlib.MapClaims, bool) {
	v, ok := ctx.Value(ctxClaimsKey{}).(jwtlib.MapClaims)
	return v, ok
}
