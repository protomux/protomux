package basicauth

import (
	"context"
	"encoding/base64"
	"errors"
	"net/http"
	"strings"
)

// New validates HTTP Basic credentials during upgrade.
func New(user, pass string) func(r *http.Request) (context.Context, error) {
	return func(r *http.Request) (context.Context, error) {
		h := r.Header.Get("Authorization")
		if h == "" {
			return nil, errors.New("missing authorization header")
		}
		parts := strings.SplitN(h, " ", 2)
		if len(parts) != 2 || !strings.EqualFold(parts[0], "Basic") {
			return nil, errors.New("invalid authorization scheme")
		}
		raw, err := base64.StdEncoding.DecodeString(parts[1])
		if err != nil {
			return nil, errors.New("invalid base64 credentials")
		}
		cred := string(raw)
		cParts := strings.SplitN(cred, ":", 2)
		if len(cParts) != 2 {
			return nil, errors.New("invalid credential format")
		}
		if cParts[0] != user || cParts[1] != pass {
			return nil, errors.New("invalid username or password")
		}
		return nil, nil
	}
}
