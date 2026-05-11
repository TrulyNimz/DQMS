package subscriber

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/dqms/websocket-gateway/internal/hub"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog/log"
)

type RedisSubscriber struct {
	rdb            *redis.Client
	hub            *hub.Hub
	queueEngineURL string
}

func New(rdb *redis.Client, h *hub.Hub, queueEngineURL string) *RedisSubscriber {
	return &RedisSubscriber{rdb: rdb, hub: h, queueEngineURL: queueEngineURL}
}

// SubscribeBranch subscribes to all queue events for a branch and fans out to hub.
func (s *RedisSubscriber) SubscribeBranch(ctx context.Context, tenantID, branchID uuid.UUID) {
	channel := fmt.Sprintf("%s:%s:events", tenantID, branchID)
	pubsub := s.rdb.Subscribe(ctx, channel)
	defer pubsub.Close()

	pingTicker := time.NewTicker(10 * time.Second)
	defer pingTicker.Stop()

	ch := pubsub.Channel()
	for {
		select {
		case <-ctx.Done():
			return
		case <-pingTicker.C:
			if err := s.rdb.Ping(ctx).Err(); err != nil {
				log.Warn().Str("branchId", branchID.String()).Err(err).Msg("Redis pub/sub health check failed")
			}
		case msg, ok := <-ch:
			if !ok {
				return
			}
			s.hub.BroadcastToBranch(tenantID, branchID, []byte(msg.Payload))
			s.maybeFireAlmostReady(ctx, tenantID, branchID, msg.Payload)
		}
	}
}

// SubscribeToken subscribes to a single token's event channel.
func (s *RedisSubscriber) SubscribeToken(ctx context.Context, tenantID, tokenID uuid.UUID) {
	channel := fmt.Sprintf("%s:token:%s:events", tenantID, tokenID)
	pubsub := s.rdb.Subscribe(ctx, channel)
	defer pubsub.Close()

	ch := pubsub.Channel()
	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-ch:
			if !ok {
				return
			}
			s.hub.BroadcastToToken(tokenID, []byte(msg.Payload))
		}
	}
}

func (s *RedisSubscriber) maybeFireAlmostReady(ctx context.Context, tenantID, branchID uuid.UUID, payload string) {
	var evt map[string]interface{}
	if err := json.Unmarshal([]byte(payload), &evt); err != nil {
		return
	}
	if evt["type"] != "TOKEN_CALLED" {
		return
	}
	queueID, _ := evt["queueId"].(string)
	if queueID == "" {
		return
	}

	key := fmt.Sprintf("%s:%s:waiting", tenantID, queueID)
	members, err := s.rdb.ZRevRange(ctx, key, 0, -1).Result()
	if err != nil || len(members) < 2 {
		return
	}
	tokenAtPos2 := members[1]
	if tid, err := uuid.Parse(strings.TrimSpace(tokenAtPos2)); err == nil {
		almostReady, _ := json.Marshal(map[string]interface{}{
			"type": "TOKEN_ALMOST_READY", "tokenId": tid,
		})
		s.hub.BroadcastToToken(tid, almostReady)
	}
}
