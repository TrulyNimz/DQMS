//go:build integration

package service_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	grpcclient "github.com/dqms/queue-engine/internal/grpc"
	"github.com/dqms/queue-engine/internal/kafka"
	"github.com/dqms/queue-engine/internal/model"
	"github.com/dqms/queue-engine/internal/repository"
	"github.com/dqms/queue-engine/internal/service"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

func TestQueueService_FullFlow(t *testing.T) {
	ctx := context.Background()

	db, err := repository.NewPostgres("postgres://dqms:dqms_secret@127.0.0.1:5433/dqms?sslmode=disable")
	if err != nil {
		t.Skip("postgres not available:", err)
	}
	rdb := redis.NewClient(&redis.Options{Addr: "127.0.0.1:6379", Password: "dqms_redis_secret", DB: 15})
	defer rdb.FlushDB(ctx)

	tokenRepo := repository.NewTokenRepository(db)
	redisRepo := repository.NewRedisRepository(rdb)
	producer := kafka.NewProducer([]string{"localhost:9092"})

	var priorityClient *grpcclient.PriorityClient // nil → base score fallback
	svc := service.New(tokenRepo, redisRepo, priorityClient, producer, 100, 180)

	tenantID := uuid.New()
	queueID := uuid.New()
	branchID := uuid.New()

	token, err := svc.Join(ctx, service.JoinRequest{
		QueueID: queueID, BranchID: branchID, TenantID: tenantID,
		Channel: model.ChannelWeb, Metadata: json.RawMessage(`{}`),
	})
	if err != nil {
		t.Fatal("join:", err)
	}
	if token.TokenNumber == "" {
		t.Error("expected token number")
	}
	if token.Status != model.StatusWaiting {
		t.Errorf("expected WAITING, got %s", token.Status)
	}

	fetched, err := svc.GetTokenWithEWT(ctx, token.ID)
	if err != nil {
		t.Fatal("get:", err)
	}
	if fetched.Position != 1 {
		t.Errorf("expected position 1, got %d", fetched.Position)
	}

	counterID := uuid.New()
	called, err := svc.CallNext(ctx, service.CallNextRequest{
		QueueID: queueID, BranchID: branchID, TenantID: tenantID,
		CounterID: counterID,
	})
	if err != nil {
		t.Fatal("call next:", err)
	}
	if called.ID != token.ID {
		t.Errorf("expected token %s to be called, got %s", token.ID, called.ID)
	}

	time.Sleep(10 * time.Millisecond)
	if _, err := svc.UpdateStatus(ctx, token.ID, model.StatusServing); err != nil {
		t.Fatal("serving:", err)
	}
	if _, err := svc.UpdateStatus(ctx, token.ID, model.StatusServed); err != nil {
		t.Fatal("served:", err)
	}

	final, _ := svc.GetTokenWithEWT(ctx, token.ID)
	if final.Status != model.StatusServed {
		t.Errorf("expected SERVED, got %s", final.Status)
	}
}

func TestQueueService_InvalidTransition(t *testing.T) {
	if err := service.ValidateTransition(model.StatusServed, model.StatusWaiting); err == nil {
		t.Error("expected error for SERVED→WAITING")
	}
}
