package repository

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

type SessionRepository struct {
	rdb *redis.Client
}

func NewSessionRepository(rdb *redis.Client) *SessionRepository {
	return &SessionRepository{rdb: rdb}
}

// StoreRefreshToken persists a refresh token mapped to its user ID.
func (r *SessionRepository) StoreRefreshToken(ctx context.Context, userID, tokenID string, ttl time.Duration) error {
	key := fmt.Sprintf("session:%s:refresh:%s", userID, tokenID)
	return r.rdb.Set(ctx, key, "1", ttl).Err()
}

// ValidateRefreshToken checks that the refresh token exists (not revoked).
func (r *SessionRepository) ValidateRefreshToken(ctx context.Context, userID, tokenID string) (bool, error) {
	key := fmt.Sprintf("session:%s:refresh:%s", userID, tokenID)
	val, err := r.rdb.Exists(ctx, key).Result()
	if err != nil {
		return false, err
	}
	return val > 0, nil
}

// RevokeRefreshToken removes a specific refresh token (single logout).
func (r *SessionRepository) RevokeRefreshToken(ctx context.Context, userID, tokenID string) error {
	key := fmt.Sprintf("session:%s:refresh:%s", userID, tokenID)
	return r.rdb.Del(ctx, key).Err()
}

// RevokeAllSessions removes all sessions for a user (logout-all).
func (r *SessionRepository) RevokeAllSessions(ctx context.Context, userID string) error {
	pattern := fmt.Sprintf("session:%s:refresh:*", userID)
	keys, err := r.rdb.Keys(ctx, pattern).Result()
	if err != nil {
		return err
	}
	if len(keys) == 0 {
		return nil
	}
	return r.rdb.Del(ctx, keys...).Err()
}

// BlacklistAccessToken adds an access token JTI to a deny-list (short TTL matches access token expiry).
func (r *SessionRepository) BlacklistAccessToken(ctx context.Context, jti string, ttl time.Duration) error {
	key := fmt.Sprintf("token:blacklist:%s", jti)
	return r.rdb.Set(ctx, key, "1", ttl).Err()
}

// IsAccessTokenBlacklisted checks if an access token JTI is revoked.
func (r *SessionRepository) IsAccessTokenBlacklisted(ctx context.Context, jti string) (bool, error) {
	key := fmt.Sprintf("token:blacklist:%s", jti)
	val, err := r.rdb.Exists(ctx, key).Result()
	if err != nil {
		return false, err
	}
	return val > 0, nil
}
