package repository

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

type RedisRepository struct {
	rdb *redis.Client
}

func NewRedisRepository(rdb *redis.Client) *RedisRepository {
	return &RedisRepository{rdb: rdb}
}

func queueKey(tenantID, queueID uuid.UUID) string {
	return fmt.Sprintf("%s:%s:waiting", tenantID, queueID)
}

func statsKey(tenantID, branchID uuid.UUID) string {
	return fmt.Sprintf("%s:%s:stats", tenantID, branchID)
}

func seqKey(tenantID, queueID uuid.UUID) string {
	return fmt.Sprintf("%s:%s:seq", tenantID, queueID)
}

func tokenKey(tenantID, tokenID uuid.UUID) string {
	return fmt.Sprintf("%s:token:%s", tenantID, tokenID)
}

func deadlineKey(tenantID, tokenID uuid.UUID) string {
	return fmt.Sprintf("%s:token:%s:call_deadline", tenantID, tokenID)
}

func (r *RedisRepository) AddToQueue(ctx context.Context, tenantID, queueID, tokenID uuid.UUID, score float64) error {
	return r.rdb.ZAdd(ctx, queueKey(tenantID, queueID), redis.Z{Score: score, Member: tokenID.String()}).Err()
}

func (r *RedisRepository) UpdateScore(ctx context.Context, tenantID, queueID, tokenID uuid.UUID, score float64) error {
	return r.rdb.ZAddArgs(ctx, queueKey(tenantID, queueID), redis.ZAddArgs{
		XX:      true,
		Members: []redis.Z{{Score: score, Member: tokenID.String()}},
	}).Err()
}

func (r *RedisRepository) RemoveFromQueue(ctx context.Context, tenantID, queueID, tokenID uuid.UUID) error {
	return r.rdb.ZRem(ctx, queueKey(tenantID, queueID), tokenID.String()).Err()
}

func (r *RedisRepository) PopHighestPriority(ctx context.Context, tenantID, queueID uuid.UUID) (uuid.UUID, error) {
	result, err := r.rdb.ZPopMax(ctx, queueKey(tenantID, queueID), 1).Result()
	if err != nil {
		return uuid.Nil, fmt.Errorf("pop max: %w", err)
	}
	if len(result) == 0 {
		return uuid.Nil, fmt.Errorf("queue empty")
	}
	return uuid.Parse(result[0].Member.(string))
}

func (r *RedisRepository) GetPosition(ctx context.Context, tenantID, queueID, tokenID uuid.UUID) (int, error) {
	rank, err := r.rdb.ZRevRank(ctx, queueKey(tenantID, queueID), tokenID.String()).Result()
	if err != nil {
		return 0, fmt.Errorf("get position: %w", err)
	}
	return int(rank) + 1, nil
}

func (r *RedisRepository) QueueDepth(ctx context.Context, tenantID, queueID uuid.UUID) (int64, error) {
	return r.rdb.ZCard(ctx, queueKey(tenantID, queueID)).Result()
}

func (r *RedisRepository) NextTokenNumber(ctx context.Context, tenantID, queueID uuid.UUID) (int64, error) {
	return r.rdb.Incr(ctx, seqKey(tenantID, queueID)).Result()
}

func (r *RedisRepository) GetAvgServiceSecs(ctx context.Context, tenantID, branchID uuid.UUID) float64 {
	val, err := r.rdb.HGet(ctx, statsKey(tenantID, branchID), "avgServiceSecs").Float64()
	if err != nil {
		return 180
	}
	return val
}

func (r *RedisRepository) UpdateAvgServiceSecs(ctx context.Context, tenantID, branchID uuid.UUID, newSecs float64) error {
	old := r.GetAvgServiceSecs(ctx, tenantID, branchID)
	updated := (old * 0.85) + (newSecs * 0.15)
	return r.rdb.HSet(ctx, statsKey(tenantID, branchID), "avgServiceSecs", updated).Err()
}

func (r *RedisRepository) SetTokenHash(ctx context.Context, tenantID, tokenID uuid.UUID, fields map[string]interface{}) error {
	return r.rdb.HSet(ctx, tokenKey(tenantID, tokenID), fields).Err()
}

func (r *RedisRepository) PublishEvent(ctx context.Context, channel string, payload interface{}) error {
	return r.rdb.Publish(ctx, channel, payload).Err()
}

func (r *RedisRepository) SetCallDeadline(ctx context.Context, tenantID, tokenID uuid.UUID, ttl time.Duration) error {
	return r.rdb.Set(ctx, deadlineKey(tenantID, tokenID), tokenID.String(), ttl).Err()
}

func (r *RedisRepository) DeleteCallDeadline(ctx context.Context, tenantID, tokenID uuid.UUID) error {
	return r.rdb.Del(ctx, deadlineKey(tenantID, tokenID)).Err()
}

func (r *RedisRepository) SubscribeKeyExpiry(ctx context.Context) <-chan *redis.Message {
	pubsub := r.rdb.PSubscribe(ctx, "__keyevent@0__:expired")
	return pubsub.Channel()
}
