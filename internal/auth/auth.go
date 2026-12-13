package auth

import (
	"crypto/subtle"
	"encoding/json"
	"net/http"
	"strings"

	"remote-compute-mcp/internal/protocol"
)

// Middleware enforces constant-time Bearer token validation on every HTTP request.
func Middleware(token string, next http.Handler) http.Handler {
	expected := []byte(token)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if len(expected) == 0 {
			writeUnauthorized(w, "worker token is not configured")
			return
		}
		header := r.Header.Get("Authorization")
		const prefix = "Bearer "
		if !strings.HasPrefix(header, prefix) {
			writeUnauthorized(w, "missing or invalid Authorization header")
			return
		}
		provided := []byte(strings.TrimPrefix(header, prefix))
		if len(provided) != len(expected) || subtle.ConstantTimeCompare(provided, expected) != 1 {
			writeUnauthorized(w, "invalid bearer token")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func writeUnauthorized(w http.ResponseWriter, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusUnauthorized)
	_ = json.NewEncoder(w).Encode(protocol.ErrorResponse{
		Error: msg,
		Code:  "unauthorized",
	})
}
