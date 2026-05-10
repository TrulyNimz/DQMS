# ADR 001 — Go for Backend Microservices

**Status:** Accepted  
**Date:** 2026-04-22

## Context

We need a backend runtime for queue-critical services. The Queue Engine and WebSocket Gateway must handle thousands of concurrent connections with sub-500ms latency.

## Decision

Use Go 1.22+ for all backend microservices.

## Rationale

- Native goroutines handle 50,000+ WebSocket connections efficiently without thread-per-connection overhead
- `gorilla/websocket` and Go's `net/http` are battle-tested for this workload
- Static binaries simplify container images (scratch/alpine, <20 MB)
- Strong standard library reduces external dependency surface area

## Consequences

- Frontend devs cannot contribute to backend without learning Go
- All services share a `go.work` workspace for cross-module refactoring
