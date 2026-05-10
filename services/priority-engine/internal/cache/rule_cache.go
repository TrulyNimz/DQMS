package cache

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/dqms/priority-engine/internal/model"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

type RuleLoader func(ctx context.Context, tenantID, queueID uuid.UUID) (*model.RuleSet, error)

type RuleCache struct {
	mu      sync.RWMutex
	entries map[string]cacheEntry
	ttl     time.Duration
	loader  RuleLoader
	redis   *redis.Client
}

type cacheEntry struct {
	ruleSet  *model.RuleSet
	loadedAt time.Time
}

func New(rdb *redis.Client, loader RuleLoader, ttl time.Duration) *RuleCache {
	return &RuleCache{
		entries: make(map[string]cacheEntry),
		ttl:     ttl,
		loader:  loader,
		redis:   rdb,
	}
}

func cacheKey(tenantID, queueID uuid.UUID) string {
	return fmt.Sprintf("%s:%s", tenantID, queueID)
}

func (c *RuleCache) Get(ctx context.Context, tenantID, queueID uuid.UUID) (*model.RuleSet, error) {
	key := cacheKey(tenantID, queueID)

	c.mu.RLock()
	entry, ok := c.entries[key]
	c.mu.RUnlock()

	if ok && time.Since(entry.loadedAt) < c.ttl {
		return entry.ruleSet, nil
	}

	return c.reload(ctx, tenantID, queueID)
}

func (c *RuleCache) reload(ctx context.Context, tenantID, queueID uuid.UUID) (*model.RuleSet, error) {
	rs, err := c.loader(ctx, tenantID, queueID)
	if err != nil {
		return nil, err
	}
	key := cacheKey(tenantID, queueID)
	c.mu.Lock()
	c.entries[key] = cacheEntry{ruleSet: rs, loadedAt: time.Now()}
	c.mu.Unlock()
	return rs, nil
}

// Invalidate removes all cache entries for a tenant, forcing reload on next Get.
func (c *RuleCache) Invalidate(tenantID uuid.UUID) {
	prefix := tenantID.String()
	c.mu.Lock()
	defer c.mu.Unlock()
	for k := range c.entries {
		if len(k) >= 36 && k[:36] == prefix {
			delete(c.entries, k)
		}
	}
}

// SubscribeReloads listens on Redis pub/sub for cache invalidation signals.
// Channel pattern: priority:rules:{tenantId}:reload
// Blocks until ctx is cancelled.
func (c *RuleCache) SubscribeReloads(ctx context.Context) {
	pubsub := c.redis.PSubscribe(ctx, "priority:rules:*:reload")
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
			// Channel format: priority:rules:{tenantId}:reload
			// Extract the tenantId (UUID = 36 chars) from position 16
			channel := msg.Channel
			const prefix = "priority:rules:"
			const suffix = ":reload"
			if len(channel) > len(prefix)+len(suffix) {
				tenantIDStr := channel[len(prefix) : len(channel)-len(suffix)]
				if tid, err := uuid.Parse(tenantIDStr); err == nil {
					c.Invalidate(tid)
				}
			}
		}
	}
}
