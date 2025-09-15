package cors

import (
	"context"
	"errors"
	"net/http"
	"strings"
)

// New middleware enforcing origin allow list.
func New(allowed []string) func(r *http.Request) (context.Context, error) {
	norm := make([]string, 0, len(allowed))
	for _, v := range allowed {
		v = strings.TrimSpace(strings.ToLower(v))
		if v != "" {
			norm = append(norm, v)
		}
	}
	return func(r *http.Request) (context.Context, error) {
		if len(norm) == 0 {
			return nil, nil
		}
		o := strings.ToLower(r.Header.Get("Origin"))
		if o == "" {
			return nil, errors.New("missing origin")
		}
		for _, a := range norm {
			if a == "*" {
				return nil, nil
			}
			if strings.HasSuffix(a, "*") && strings.HasPrefix(o, strings.TrimSuffix(a, "*")) {
				return nil, nil
			}
			if o == a {
				return nil, nil
			}
		}
		return nil, errors.New("origin not allowed")
	}
}
