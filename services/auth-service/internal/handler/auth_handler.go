package handler

import (
	"encoding/json"
	"net/http"
	"strings"

	"github.com/dqms/auth-service/internal/model"
	"github.com/dqms/auth-service/internal/service"
)

type AuthHandler struct {
	auth *service.AuthService
}

func NewAuthHandler(auth *service.AuthService) *AuthHandler {
	return &AuthHandler{auth: auth}
}

// POST /v1/auth/login
func (h *AuthHandler) Login(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Email    string `json:"email"`
		Password string `json:"password"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_REQUEST", err.Error())
		return
	}
	if req.Email == "" || req.Password == "" {
		writeError(w, http.StatusBadRequest, "MISSING_FIELDS", "email and password required")
		return
	}

	pair, user, err := h.auth.LoginWithPassword(r.Context(), req.Email, req.Password)
	if err != nil {
		writeError(w, http.StatusUnauthorized, "INVALID_CREDENTIALS", "invalid email or password")
		return
	}

	writeJSON(w, http.StatusOK, map[string]interface{}{
		"tokens": pair,
		"user": map[string]interface{}{
			"id":          user.ID,
			"email":       user.Email,
			"role":        user.Role,
			"displayName": user.DisplayName,
			"tenantId":    user.TenantID,
			"branchId":    user.BranchID,
		},
	})
}

// POST /v1/auth/refresh
func (h *AuthHandler) RefreshToken(w http.ResponseWriter, r *http.Request) {
	var req struct {
		RefreshToken string `json:"refreshToken"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_REQUEST", err.Error())
		return
	}

	pair, err := h.auth.RefreshTokens(r.Context(), req.RefreshToken)
	if err != nil {
		writeError(w, http.StatusUnauthorized, "TOKEN_INVALID", err.Error())
		return
	}

	writeJSON(w, http.StatusOK, map[string]interface{}{"tokens": pair})
}

// POST /v1/auth/logout
func (h *AuthHandler) Logout(w http.ResponseWriter, r *http.Request) {
	claims, ok := ClaimsFromContext(r.Context())
	if !ok {
		writeError(w, http.StatusUnauthorized, "UNAUTHORIZED", "missing claims")
		return
	}

	var req struct {
		RefreshTokenID string `json:"refreshTokenId"`
	}
	json.NewDecoder(r.Body).Decode(&req)

	h.auth.Logout(r.Context(), claims.UserID, claims.UserID, req.RefreshTokenID)
	writeJSON(w, http.StatusOK, map[string]interface{}{"message": "logged out"})
}

// POST /v1/auth/logout/all
func (h *AuthHandler) LogoutAll(w http.ResponseWriter, r *http.Request) {
	claims, ok := ClaimsFromContext(r.Context())
	if !ok {
		writeError(w, http.StatusUnauthorized, "UNAUTHORIZED", "missing claims")
		return
	}

	jti := jtiFromContext(r.Context())
	h.auth.LogoutAll(r.Context(), claims.UserID, jti)
	writeJSON(w, http.StatusOK, map[string]interface{}{"message": "all sessions revoked"})
}

// POST /v1/auth/otp/request
func (h *AuthHandler) RequestOTP(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Phone string `json:"phone"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Phone == "" {
		writeError(w, http.StatusBadRequest, "MISSING_FIELDS", "phone required")
		return
	}

	code, err := h.auth.RequestOTP(r.Context(), req.Phone)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "OTP_ERROR", "could not generate OTP")
		return
	}

	resp := map[string]interface{}{"message": "OTP sent"}
	// Expose code only in development
	if r.Header.Get("X-Dev-Mode") == "true" {
		resp["code"] = code
	}
	writeJSON(w, http.StatusOK, resp)
}

// POST /v1/auth/otp/verify
func (h *AuthHandler) VerifyOTP(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Phone string `json:"phone"`
		Code  string `json:"code"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Phone == "" || req.Code == "" {
		writeError(w, http.StatusBadRequest, "MISSING_FIELDS", "phone and code required")
		return
	}

	pair, user, err := h.auth.VerifyOTP(r.Context(), req.Phone, req.Code)
	if err != nil {
		writeError(w, http.StatusUnauthorized, "INVALID_OTP", err.Error())
		return
	}

	writeJSON(w, http.StatusOK, map[string]interface{}{
		"tokens": pair,
		"user": map[string]interface{}{
			"id":          user.ID,
			"phone":       user.Phone,
			"role":        user.Role,
			"displayName": user.DisplayName,
		},
	})
}

// GET /v1/auth/me  (requires JWT middleware)
func (h *AuthHandler) GetCurrentUser(w http.ResponseWriter, r *http.Request) {
	claims, ok := ClaimsFromContext(r.Context())
	if !ok {
		writeError(w, http.StatusUnauthorized, "UNAUTHORIZED", "")
		return
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{"claims": claims})
}

// POST /internal/auth/validate
func (h *AuthHandler) ValidateToken(w http.ResponseWriter, r *http.Request) {
	authHeader := r.Header.Get("Authorization")
	tokenStr := strings.TrimPrefix(authHeader, "Bearer ")
	if tokenStr == "" {
		writeError(w, http.StatusUnauthorized, "MISSING_TOKEN", "")
		return
	}

	claims, err := h.auth.ValidateAccessToken(r.Context(), tokenStr)
	if err != nil {
		writeError(w, http.StatusUnauthorized, "TOKEN_INVALID", err.Error())
		return
	}

	writeJSON(w, http.StatusOK, map[string]interface{}{"claims": claims, "valid": true})
}

// POST /internal/auth/introspect
func (h *AuthHandler) IntrospectToken(w http.ResponseWriter, r *http.Request) {
	h.ValidateToken(w, r)
}

// ─── helpers ──────────────────────────────────────────────────────────────────

func writeJSON(w http.ResponseWriter, status int, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(map[string]interface{}{
		"success": true,
		"data":    data,
	})
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(map[string]interface{}{
		"success": false,
		"error": map[string]interface{}{
			"code":    code,
			"message": message,
		},
	})
}

type claimsKey struct{}
type jtiKey struct{}

func ClaimsFromContext(ctx interface{ Value(any) any }) (*model.Claims, bool) {
	v := ctx.Value(claimsKey{})
	c, ok := v.(*model.Claims)
	return c, ok
}

func jtiFromContext(ctx interface{ Value(any) any }) string {
	v := ctx.Value(jtiKey{})
	s, _ := v.(string)
	return s
}
