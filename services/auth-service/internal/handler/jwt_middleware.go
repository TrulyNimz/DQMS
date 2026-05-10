package handler

import (
	"context"
	"net/http"
	"strings"

	"github.com/dqms/auth-service/internal/service"
)

func JWTMiddleware(tokenSvc *service.TokenService) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			authHeader := r.Header.Get("Authorization")
			tokenStr := strings.TrimPrefix(authHeader, "Bearer ")
			if tokenStr == "" || tokenStr == authHeader {
				writeError(w, http.StatusUnauthorized, "MISSING_TOKEN", "Authorization header required")
				return
			}

			parsed, err := tokenSvc.ParseAccessToken(tokenStr)
			if err != nil {
				writeError(w, http.StatusUnauthorized, "TOKEN_INVALID", "invalid or expired token")
				return
			}

			ctx := context.WithValue(r.Context(), claimsKey{}, &parsed.Claims)
			ctx = context.WithValue(ctx, jtiKey{}, parsed.JTI)
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}
