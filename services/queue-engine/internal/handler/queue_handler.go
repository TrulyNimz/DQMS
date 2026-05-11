package handler

import (
	"encoding/json"
	"net/http"

	"github.com/dqms/queue-engine/internal/model"
	"github.com/dqms/queue-engine/internal/service"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
)

type QueueHandler struct{ svc *service.QueueService }

func NewQueueHandler(svc *service.QueueService) *QueueHandler { return &QueueHandler{svc: svc} }

func writeJSON(w http.ResponseWriter, status int, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(map[string]interface{}{"success": true, "data": data})
}

func writeError(w http.ResponseWriter, status int, code, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(map[string]interface{}{
		"success": false,
		"error":   map[string]string{"code": code, "message": msg},
	})
}

func (h *QueueHandler) Join(w http.ResponseWriter, r *http.Request) {
	queueID, err := uuid.Parse(chi.URLParam(r, "queueId"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_QUEUE_ID", "invalid queueId")
		return
	}

	var body struct {
		Channel     string          `json:"channel"`
		CustomerRef string          `json:"customerRef"`
		Metadata    json.RawMessage `json:"metadata"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_BODY", err.Error())
		return
	}

	tenantID, _ := uuid.Parse(r.Header.Get("X-Tenant-ID"))
	branchID, _ := uuid.Parse(r.Header.Get("X-Branch-ID"))

	token, err := h.svc.Join(r.Context(), service.JoinRequest{
		QueueID:     queueID,
		BranchID:    branchID,
		TenantID:    tenantID,
		Channel:     model.TokenChannel(body.Channel),
		CustomerRef: body.CustomerRef,
		Metadata:    body.Metadata,
	})
	if err != nil {
		writeError(w, http.StatusInternalServerError, "JOIN_FAILED", err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, token)
}

func (h *QueueHandler) CallNext(w http.ResponseWriter, r *http.Request) {
	queueID, err := uuid.Parse(chi.URLParam(r, "queueId"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_QUEUE_ID", "invalid queueId")
		return
	}

	var body struct {
		CounterID string  `json:"counterId"`
		AgentID   *string `json:"agentId"`
	}
	json.NewDecoder(r.Body).Decode(&body)

	counterID, _ := uuid.Parse(body.CounterID)
	tenantID, _ := uuid.Parse(r.Header.Get("X-Tenant-ID"))
	branchID, _ := uuid.Parse(r.Header.Get("X-Branch-ID"))

	var agentID *uuid.UUID
	if body.AgentID != nil {
		if id, err := uuid.Parse(*body.AgentID); err == nil {
			agentID = &id
		}
	}

	token, err := h.svc.CallNext(r.Context(), service.CallNextRequest{
		QueueID:   queueID,
		BranchID:  branchID,
		TenantID:  tenantID,
		CounterID: counterID,
		AgentID:   agentID,
	})
	if err != nil {
		writeError(w, http.StatusConflict, "QUEUE_EMPTY", "no tokens waiting")
		return
	}
	writeJSON(w, http.StatusOK, token)
}
