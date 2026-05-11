package hub

import (
	"sync"

	"github.com/google/uuid"
)

type ClientType string

const (
	ClientTypeStaff    ClientType = "staff"
	ClientTypeCustomer ClientType = "customer"
	ClientTypeAnon     ClientType = "anon"
)

type Sender interface {
	Send(msg []byte) error
}

type connEntry struct {
	connID     uuid.UUID
	branchID   uuid.UUID
	tenantID   uuid.UUID
	tokenID    uuid.UUID
	clientType ClientType
	sender     Sender
}

type Hub struct {
	mu       sync.RWMutex
	conns    map[uuid.UUID]*connEntry
	byBranch map[uuid.UUID]map[uuid.UUID]struct{}
	byToken  map[uuid.UUID]map[uuid.UUID]struct{}
}

func New() *Hub {
	return &Hub{
		conns:    make(map[uuid.UUID]*connEntry),
		byBranch: make(map[uuid.UUID]map[uuid.UUID]struct{}),
		byToken:  make(map[uuid.UUID]map[uuid.UUID]struct{}),
	}
}

func (h *Hub) Register(connID, branchID, tenantID, tokenID uuid.UUID, ct ClientType, sender Sender) {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.conns[connID] = &connEntry{connID: connID, branchID: branchID, tenantID: tenantID, tokenID: tokenID, clientType: ct, sender: sender}

	if _, ok := h.byBranch[branchID]; !ok {
		h.byBranch[branchID] = make(map[uuid.UUID]struct{})
	}
	h.byBranch[branchID][connID] = struct{}{}

	if tokenID != uuid.Nil {
		if _, ok := h.byToken[tokenID]; !ok {
			h.byToken[tokenID] = make(map[uuid.UUID]struct{})
		}
		h.byToken[tokenID][connID] = struct{}{}
	}
}

func (h *Hub) Unregister(connID uuid.UUID) {
	h.mu.Lock()
	defer h.mu.Unlock()

	entry, ok := h.conns[connID]
	if !ok {
		return
	}
	delete(h.conns, connID)
	delete(h.byBranch[entry.branchID], connID)
	if entry.tokenID != uuid.Nil {
		delete(h.byToken[entry.tokenID], connID)
	}
}

func (h *Hub) BroadcastToBranch(tenantID, branchID uuid.UUID, msg []byte) {
	h.mu.RLock()
	connIDs := copySet(h.byBranch[branchID])
	h.mu.RUnlock()

	for cid := range connIDs {
		h.mu.RLock()
		entry := h.conns[cid]
		h.mu.RUnlock()
		if entry != nil && entry.tenantID == tenantID {
			entry.sender.Send(msg)
		}
	}
}

func (h *Hub) BroadcastToToken(tokenID uuid.UUID, msg []byte) {
	h.mu.RLock()
	connIDs := copySet(h.byToken[tokenID])
	h.mu.RUnlock()

	for cid := range connIDs {
		h.mu.RLock()
		entry := h.conns[cid]
		h.mu.RUnlock()
		if entry != nil {
			entry.sender.Send(msg)
		}
	}
}

func (h *Hub) ConnCount() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.conns)
}

func copySet(m map[uuid.UUID]struct{}) map[uuid.UUID]struct{} {
	out := make(map[uuid.UUID]struct{}, len(m))
	for k := range m {
		out[k] = struct{}{}
	}
	return out
}
