package service

import (
	"crypto/rsa"
	"fmt"
	"os"
	"time"

	"github.com/dqms/auth-service/internal/model"
	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
)

type dqmsClaims struct {
	jwt.RegisteredClaims
	TenantID string         `json:"tenantId,omitempty"`
	BranchID string         `json:"branchId,omitempty"`
	Role     model.UserRole `json:"role"`
	Email    string         `json:"email,omitempty"`
}

type TokenService struct {
	privateKey      *rsa.PrivateKey
	publicKey       *rsa.PublicKey
	accessExpiryS   int
	refreshExpiryS  int
}

func NewTokenService(privPath, pubPath string, accessExpiry, refreshExpiry int) (*TokenService, error) {
	privBytes, err := os.ReadFile(privPath)
	if err != nil {
		return nil, fmt.Errorf("reading private key: %w", err)
	}
	privateKey, err := jwt.ParseRSAPrivateKeyFromPEM(privBytes)
	if err != nil {
		return nil, fmt.Errorf("parsing private key: %w", err)
	}

	pubBytes, err := os.ReadFile(pubPath)
	if err != nil {
		return nil, fmt.Errorf("reading public key: %w", err)
	}
	publicKey, err := jwt.ParseRSAPublicKeyFromPEM(pubBytes)
	if err != nil {
		return nil, fmt.Errorf("parsing public key: %w", err)
	}

	return &TokenService{
		privateKey:     privateKey,
		publicKey:      publicKey,
		accessExpiryS:  accessExpiry,
		refreshExpiryS: refreshExpiry,
	}, nil
}

func (s *TokenService) IssueAccessToken(claims model.Claims) (string, string, error) {
	jti := uuid.New().String()
	now := time.Now()

	c := dqmsClaims{
		RegisteredClaims: jwt.RegisteredClaims{
			Subject:   claims.UserID,
			IssuedAt:  jwt.NewNumericDate(now),
			ExpiresAt: jwt.NewNumericDate(now.Add(time.Duration(s.accessExpiryS) * time.Second)),
			ID:        jti,
			Issuer:    "dqms-auth-service",
		},
		TenantID: claims.TenantID,
		BranchID: claims.BranchID,
		Role:     claims.Role,
		Email:    claims.Email,
	}

	token := jwt.NewWithClaims(jwt.SigningMethodRS256, c)
	signed, err := token.SignedString(s.privateKey)
	return signed, jti, err
}

func (s *TokenService) IssueRefreshToken(userID string) (string, string, error) {
	jti := uuid.New().String()
	now := time.Now()

	c := jwt.RegisteredClaims{
		Subject:   userID,
		IssuedAt:  jwt.NewNumericDate(now),
		ExpiresAt: jwt.NewNumericDate(now.Add(time.Duration(s.refreshExpiryS) * time.Second)),
		ID:        jti,
		Issuer:    "dqms-auth-service",
	}

	token := jwt.NewWithClaims(jwt.SigningMethodRS256, c)
	signed, err := token.SignedString(s.privateKey)
	return signed, jti, err
}

type ParsedAccessToken struct {
	model.Claims
	JTI string
}

func (s *TokenService) ParseAccessToken(tokenStr string) (*ParsedAccessToken, error) {
	token, err := jwt.ParseWithClaims(tokenStr, &dqmsClaims{}, func(t *jwt.Token) (interface{}, error) {
		if _, ok := t.Method.(*jwt.SigningMethodRSA); !ok {
			return nil, fmt.Errorf("unexpected signing method: %v", t.Header["alg"])
		}
		return s.publicKey, nil
	})
	if err != nil {
		return nil, err
	}
	c, ok := token.Claims.(*dqmsClaims)
	if !ok || !token.Valid {
		return nil, fmt.Errorf("invalid token")
	}
	return &ParsedAccessToken{
		Claims: model.Claims{
			UserID:   c.Subject,
			TenantID: c.TenantID,
			BranchID: c.BranchID,
			Role:     c.Role,
			Email:    c.Email,
		},
		JTI: c.ID,
	}, nil
}

func (s *TokenService) ParseRefreshToken(tokenStr string) (*jwt.RegisteredClaims, error) {
	token, err := jwt.ParseWithClaims(tokenStr, &jwt.RegisteredClaims{}, func(t *jwt.Token) (interface{}, error) {
		if _, ok := t.Method.(*jwt.SigningMethodRSA); !ok {
			return nil, fmt.Errorf("unexpected signing method: %v", t.Header["alg"])
		}
		return s.publicKey, nil
	})
	if err != nil {
		return nil, err
	}
	claims, ok := token.Claims.(*jwt.RegisteredClaims)
	if !ok || !token.Valid {
		return nil, fmt.Errorf("invalid refresh token")
	}
	return claims, nil
}

func (s *TokenService) AccessExpiry() time.Duration {
	return time.Duration(s.accessExpiryS) * time.Second
}

func (s *TokenService) RefreshExpiry() time.Duration {
	return time.Duration(s.refreshExpiryS) * time.Second
}
