package noshow

import (
	"context"
	"strings"

	"github.com/dqms/queue-engine/internal/model"
	"github.com/dqms/queue-engine/internal/service"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog/log"
)

type Enforcer struct {
	rdb *redis.Client
	svc *service.QueueService
}

func New(rdb *redis.Client, svc *service.QueueService) *Enforcer {
	return &Enforcer{rdb: rdb, svc: svc}
}

// Run subscribes to Redis keyspace expiry events and fires NO_SHOW transitions.
// Blocks until ctx is cancelled.
func (e *Enforcer) Run(ctx context.Context) {
	e.rdb.ConfigSet(ctx, "notify-keyspace-events", "Ex")

	pubsub := e.rdb.PSubscribe(ctx, "__keyevent@0__:expired")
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
			key := msg.Payload
			if !strings.HasSuffix(key, ":call_deadline") {
				continue
			}
			parts := strings.Split(key, ":token:")
			if len(parts) != 2 {
				continue
			}
			tokenPart := strings.TrimSuffix(parts[1], ":call_deadline")
			tokenID, err := uuid.Parse(tokenPart)
			if err != nil {
				continue
			}
			log.Info().Str("tokenId", tokenID.String()).Msg("no-show deadline expired, firing NO_SHOW")
			if _, err := e.svc.UpdateStatus(ctx, tokenID, model.StatusNoShow); err != nil {
				log.Warn().Err(err).Str("tokenId", tokenID.String()).Msg("no-show transition failed")
			}
		}
	}
}
