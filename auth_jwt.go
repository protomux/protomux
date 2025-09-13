package protomux

import (
	"errors"
	"net/http"
	"strings"

	jwt "github.com/golang-jwt/jwt/v5"
)

// JWTValidator validates JWT tokens on upgrade.
type JWTValidator interface{ ValidateRequest(r *http.Request) error }

type HSJWTValidator struct{ secret []byte }

func (v *HSJWTValidator) ValidateRequest(r *http.Request) error {
	h := r.Header.Get("Authorization")
	if h == "" {
		return errors.New("missing auth header")
	}
	parts := strings.SplitN(h, " ", 2)
	if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") {
		return errors.New("invalid auth header")
	}
	tok, err := jwt.Parse(parts[1], func(t *jwt.Token) (any, error) { return v.secret, nil })
	if err != nil || !tok.Valid {
		return errors.New("invalid token")
	}
	return nil
}
