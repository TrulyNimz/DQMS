//go:build integration

package repository_test

import (
	"context"
	"testing"

	"github.com/dqms/queue-engine/internal/repository"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

func testRedis(t *testing.T) *redis.Client {
	t.Helper()
	rdb := redis.NewClient(&redis.Options{
		Addr:     "127.0.0.1:6379",
		Password: "dqms_redis_secret",
		DB:       15,
	})
	t.Cleanup(func() { rdb.FlushDB(context.Background()); rdb.Close() })
	return rdb
}

func TestRedisRepository_AddAndPopMax(t *testing.T) {
	ctx := context.Background()
	rdb := testRedis(t)
	repo := repository.NewRedisRepository(rdb)

	tenantID := uuid.New()
	queueID := uuid.New()
	token1 := uuid.New()
	token2 := uuid.New()

	repo.AddToQueue(ctx, tenantID, queueID, token1, 100)
	repo.AddToQueue(ctx, tenantID, queueID, token2, 500)

	popped, err := repo.PopHighestPriority(ctx, tenantID, queueID)
	if err != nil {
		t.Fatal(err)
	}
	if popped != token2 {
		t.Errorf("expected token2 (score 500) to be popped first, got %s", popped)
	}
}

func TestRedisRepository_Position(t *testing.T) {
	ctx := context.Background()
	rdb := testRedis(t)
	repo := repository.NewRedisRepository(rdb)

	tenantID := uuid.New()
	queueID := uuid.New()
	t1, t2, t3 := uuid.New(), uuid.New(), uuid.New()

	repo.AddToQueue(ctx, tenantID, queueID, t1, 100)
	repo.AddToQueue(ctx, tenantID, queueID, t2, 200)
	repo.AddToQueue(ctx, tenantID, queueID, t3, 300)

	pos, err := repo.GetPosition(ctx, tenantID, queueID, t1)
	if err != nil {
		t.Fatal(err)
	}
	if pos != 3 {
		t.Errorf("expected position 3, got %d", pos)
	}
}

func TestRedisRepository_NextTokenNumber(t *testing.T) {
	ctx := context.Background()
	rdb := testRedis(t)
	repo := repository.NewRedisRepository(rdb)

	tenantID := uuid.New()
	queueID := uuid.New()

	n1, _ := repo.NextTokenNumber(ctx, tenantID, queueID)
	n2, _ := repo.NextTokenNumber(ctx, tenantID, queueID)
	n3, _ := repo.NextTokenNumber(ctx, tenantID, queueID)

	if n1 != 1 || n2 != 2 || n3 != 3 {
		t.Errorf("expected 1,2,3 got %d,%d,%d", n1, n2, n3)
	}
}
