package service

import (
	"context"
	"crypto/rand"
	"fmt"
	"math/big"
	"time"

	"github.com/dqms/auth-service/internal/model"
	"github.com/dqms/auth-service/internal/repository"
	"github.com/google/uuid"
	"golang.org/x/crypto/bcrypt"
)

type AuthService struct {
	users    *repository.UserRepository
	sessions *repository.SessionRepository
	tokens   *TokenService
}

func NewAuthService(users *repository.UserRepository, sessions *repository.SessionRepository, tokens *TokenService) *AuthService {
	return &AuthService{users: users, sessions: sessions, tokens: tokens}
}

func (s *AuthService) LoginWithPassword(ctx context.Context, email, password string) (*model.TokenPair, *model.User, error) {
	user, err := s.users.FindByEmail(ctx, email)
	if err != nil {
		return nil, nil, fmt.Errorf("invalid credentials")
	}

	if user.PasswordHash == nil {
		return nil, nil, fmt.Errorf("invalid credentials")
	}

	if err := bcrypt.CompareHashAndPassword([]byte(*user.PasswordHash), []byte(password)); err != nil {
		return nil, nil, fmt.Errorf("invalid credentials")
	}

	pair, err := s.issueTokenPair(ctx, user)
	return pair, user, err
}

func (s *AuthService) RefreshTokens(ctx context.Context, refreshToken string) (*model.TokenPair, error) {
	claims, err := s.tokens.ParseRefreshToken(refreshToken)
	if err != nil {
		return nil, fmt.Errorf("invalid refresh token")
	}

	valid, err := s.sessions.ValidateRefreshToken(ctx, claims.Subject, claims.ID)
	if err != nil || !valid {
		return nil, fmt.Errorf("refresh token revoked or expired")
	}

	// Rotate: revoke old token
	if err := s.sessions.RevokeRefreshToken(ctx, claims.Subject, claims.ID); err != nil {
		return nil, err
	}

	user, err := s.users.FindByID(ctx, mustParseUUID(claims.Subject))
	if err != nil {
		return nil, fmt.Errorf("user not found")
	}

	return s.issueTokenPair(ctx, user)
}

func (s *AuthService) Logout(ctx context.Context, userID, jti, refreshTokenID string) error {
	if jti != "" {
		_ = s.sessions.BlacklistAccessToken(ctx, jti, s.tokens.AccessExpiry())
	}
	if refreshTokenID != "" {
		_ = s.sessions.RevokeRefreshToken(ctx, userID, refreshTokenID)
	}
	return nil
}

func (s *AuthService) LogoutAll(ctx context.Context, userID, jti string) error {
	if jti != "" {
		_ = s.sessions.BlacklistAccessToken(ctx, jti, s.tokens.AccessExpiry())
	}
	return s.sessions.RevokeAllSessions(ctx, userID)
}

func (s *AuthService) RequestOTP(ctx context.Context, phone string) (string, error) {
	code, err := generateOTPCode(6)
	if err != nil {
		return "", err
	}
	expiresAt := time.Now().Add(10 * time.Minute)
	if err := s.users.UpsertOTP(ctx, phone, code, expiresAt); err != nil {
		return "", err
	}
	// In production this is dispatched to the notification service.
	// Return code only in development — in prod callers never see it.
	return code, nil
}

func (s *AuthService) VerifyOTP(ctx context.Context, phone, code string) (*model.TokenPair, *model.User, error) {
	valid, err := s.users.ConsumeOTP(ctx, phone, code)
	if err != nil || !valid {
		return nil, nil, fmt.Errorf("invalid or expired OTP")
	}

	user, err := s.users.FindByPhone(ctx, phone)
	if err != nil {
		// Auto-create anonymous customer account on first OTP login
		user = &model.User{
			Phone:       &phone,
			Role:        model.RoleCustomer,
			DisplayName: phone,
			IsActive:    true,
		}
		if createErr := s.users.Create(ctx, user); createErr != nil {
			return nil, nil, createErr
		}
	}

	pair, err := s.issueTokenPair(ctx, user)
	return pair, user, err
}

func (s *AuthService) ValidateAccessToken(ctx context.Context, tokenStr string) (*model.Claims, error) {
	claims, err := s.tokens.ParseAccessToken(tokenStr)
	if err != nil {
		return nil, err
	}

	blacklisted, err := s.sessions.IsAccessTokenBlacklisted(ctx, claims.ID)
	if err != nil {
		return nil, err
	}
	if blacklisted {
		return nil, fmt.Errorf("token revoked")
	}

	return &model.Claims{
		UserID:   claims.Subject,
		TenantID: claims.TenantID,
		BranchID: claims.BranchID,
		Role:     claims.Role,
		Email:    claims.Email,
	}, nil
}

// ─── private ─────────────────────────────────────────────────────────────────

func (s *AuthService) issueTokenPair(ctx context.Context, user *model.User) (*model.TokenPair, error) {
	claims := model.Claims{
		UserID: user.ID.String(),
		Role:   user.Role,
	}
	if user.TenantID != nil {
		claims.TenantID = user.TenantID.String()
	}
	if user.BranchID != nil {
		claims.BranchID = user.BranchID.String()
	}
	if user.Email != nil {
		claims.Email = *user.Email
	}

	accessToken, _, err := s.tokens.IssueAccessToken(claims)
	if err != nil {
		return nil, err
	}

	refreshToken, refreshJTI, err := s.tokens.IssueRefreshToken(user.ID.String())
	if err != nil {
		return nil, err
	}

	if err := s.sessions.StoreRefreshToken(ctx, user.ID.String(), refreshJTI, s.tokens.RefreshExpiry()); err != nil {
		return nil, err
	}

	return &model.TokenPair{
		AccessToken:  accessToken,
		RefreshToken: refreshToken,
		ExpiresIn:    s.tokens.accessExpiryS,
		TokenType:    "Bearer",
	}, nil
}

func generateOTPCode(digits int) (string, error) {
	max := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(digits)), nil)
	n, err := rand.Int(rand.Reader, max)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%0*d", digits, n), nil
}

func mustParseUUID(s string) uuid.UUID {
	id, _ := uuid.Parse(s)
	return id
}
