package handler

import (
	"context"
	"net/http"

	"github.com/dqms/websocket-gateway/internal/conn"
	"github.com/dqms/websocket-gateway/internal/hub"
	"github.com/dqms/websocket-gateway/internal/subscriber"
	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"github.com/rs/zerolog/log"
)

var upgrader = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
	CheckOrigin:     func(r *http.Request) bool { return true },
}

type WSHandler struct {
	hub *hub.Hub
	sub *subscriber.RedisSubscriber
}

func New(h *hub.Hub, sub *subscriber.RedisSubscriber) *WSHandler {
	return &WSHandler{hub: h, sub: sub}
}

func (h *WSHandler) Staff(w http.ResponseWriter, r *http.Request) {
	tenantID, err := uuid.Parse(r.Header.Get("X-Tenant-ID"))
	branchID, err2 := uuid.Parse(r.Header.Get("X-Branch-ID"))
	if err != nil || err2 != nil {
		http.Error(w, "missing tenant/branch headers", http.StatusUnauthorized)
		return
	}

	ws, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Error().Err(err).Msg("upgrade failed")
		return
	}

	connID := uuid.New()
	c := conn.New(ws)
	h.hub.Register(connID, branchID, tenantID, uuid.Nil, hub.ClientTypeStaff, c)

	ctx, cancel := context.WithCancel(r.Context())
	go c.WritePump()
	go h.sub.SubscribeBranch(ctx, tenantID, branchID)
	c.ReadPump(func() {
		cancel()
		h.hub.Unregister(connID)
	})
}

func (h *WSHandler) Customer(w http.ResponseWriter, r *http.Request) {
	tenantID, _ := uuid.Parse(r.Header.Get("X-Tenant-ID"))
	branchID, _ := uuid.Parse(r.Header.Get("X-Branch-ID"))

	var tokenID uuid.UUID
	clientType := hub.ClientTypeCustomer

	if tid := r.URL.Query().Get("tokenId"); tid != "" {
		tokenID, _ = uuid.Parse(tid)
		clientType = hub.ClientTypeAnon
	} else {
		tokenID, _ = uuid.Parse(r.Header.Get("X-Token-ID"))
	}

	ws, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}

	connID := uuid.New()
	c := conn.New(ws)
	h.hub.Register(connID, branchID, tenantID, tokenID, clientType, c)

	ctx, cancel := context.WithCancel(r.Context())
	go c.WritePump()
	if tokenID != uuid.Nil {
		go h.sub.SubscribeToken(ctx, tenantID, tokenID)
	}
	c.ReadPump(func() {
		cancel()
		h.hub.Unregister(connID)
	})
}
