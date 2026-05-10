# ADR 002 — Redis Sorted Sets for Live Queue State

**Status:** Accepted  
**Date:** 2026-04-22

## Context

Queue ordering must reflect dynamic priority scores that change as customers wait. A relational DB cannot efficiently support O(log N) insertion and O(1) pop-max on a live ordered set.

## Decision

Use Redis Sorted Sets as the primary live queue data structure:
- `ZADD queue:{queueId}:waiting {priorityScore} {tokenId}` on join
- `ZREVPOPMAX` on "call next" to atomically pop highest-priority token
- All real-time token state in Redis Hashes; PostgreSQL is the durable write-through store

## Rationale

- `ZREVPOPMAX` is atomic — no race condition between "who gets called next" across multiple agent sessions
- TTL on keys provides automatic cleanup for abandoned tokens
- Redis Pub/Sub on the same cluster delivers display updates sub-100ms

## Consequences

- Redis becomes a critical path dependency; must be clustered with AOF persistence
- Priority score updates require `ZADD XX` (update-only) to avoid re-inserting cancelled tokens
