package handler

import (
	"encoding/json"
	"net/http"
	"strings"

	"github.com/dqms/queue-engine/internal/model"
	"github.com/dqms/queue-engine/internal/service"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
)

type TokenHandler struct{ svc *service.QueueService }

func NewTokenHandler(svc *service.QueueService) *TokenHandler { return &TokenHandler{svc: svc} }

func (h *TokenHandler) Get(w http.ResponseWriter, r *http.Request) {
	tokenID, err := uuid.Parse(chi.URLParam(r, "tokenId"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_TOKEN_ID", "invalid tokenId")
		return
	}
	token, err := h.svc.GetTokenWithEWT(r.Context(), tokenID)
	if err != nil {
		writeError(w, http.StatusNotFound, "TOKEN_NOT_FOUND", "token not found")
		return
	}
	writeJSON(w, http.StatusOK, token)
}

func (h *TokenHandler) UpdateStatus(w http.ResponseWriter, r *http.Request) {
	tokenID, err := uuid.Parse(chi.URLParam(r, "tokenId"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_TOKEN_ID", "invalid tokenId")
		return
	}

	var body struct {
		Status string `json:"status"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_BODY", err.Error())
		return
	}

	token, err := h.svc.UpdateStatus(r.Context(), tokenID, model.TokenStatus(body.Status))
	if err != nil {
		errMsg := err.Error()
		if strings.HasPrefix(errMsg, "INVALID_STATUS_TRANSITION") {
			writeError(w, http.StatusUnprocessableEntity, "INVALID_STATUS_TRANSITION", errMsg)
			return
		}
		writeError(w, http.StatusNotFound, "TOKEN_NOT_FOUND", errMsg)
		return
	}
	writeJSON(w, http.StatusOK, token)
}

func (h *TokenHandler) Cancel(w http.ResponseWriter, r *http.Request) {
	tokenID, err := uuid.Parse(chi.URLParam(r, "tokenId"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_TOKEN_ID", "invalid tokenId")
		return
	}
	if _, err := h.svc.UpdateStatus(r.Context(), tokenID, model.StatusCancelled); err != nil {
		writeError(w, http.StatusNotFound, "TOKEN_NOT_FOUND", err.Error())
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
