package handler

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"github.com/dqms/priority-engine/internal/cache"
	"github.com/dqms/priority-engine/internal/evaluator"
	"github.com/dqms/priority-engine/internal/model"
	"github.com/dqms/priority-engine/internal/repository"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

type RuleHandler struct {
	repo  *repository.RuleRepository
	cache *cache.RuleCache
	ev    *evaluator.Evaluator
	rdb   *redis.Client
}

func NewRuleHandler(repo *repository.RuleRepository, c *cache.RuleCache, ev *evaluator.Evaluator, rdb *redis.Client) *RuleHandler {
	return &RuleHandler{repo: repo, cache: c, ev: ev, rdb: rdb}
}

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

func (h *RuleHandler) Create(w http.ResponseWriter, r *http.Request) {
	var body struct {
		TenantID string          `json:"tenantId"`
		QueueID  *string         `json:"queueId"`
		Vertical string          `json:"vertical"`
		Name     string          `json:"name"`
		Rules    json.RawMessage `json:"rules"`
		MaxScore float64         `json:"maxScore"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_BODY", err.Error())
		return
	}
	tenantID, err := uuid.Parse(body.TenantID)
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_TENANT_ID", "invalid tenantId")
		return
	}
	rs := &model.RuleSet{
		ID:       uuid.New(),
		TenantID: tenantID,
		Vertical: body.Vertical,
		Name:     body.Name,
		Rules:    body.Rules,
		MaxScore: body.MaxScore,
	}
	if body.QueueID != nil {
		if qid, err := uuid.Parse(*body.QueueID); err == nil {
			rs.QueueID = &qid
		}
	}
	if rs.MaxScore == 0 {
		rs.MaxScore = 99999
	}
	if err := h.repo.Create(r.Context(), rs); err != nil {
		writeError(w, http.StatusInternalServerError, "CREATE_FAILED", err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, rs)
}

func (h *RuleHandler) Get(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_ID", "invalid id")
		return
	}
	rs, err := h.repo.GetByID(r.Context(), id)
	if err != nil {
		writeError(w, http.StatusNotFound, "RULE_SET_NOT_FOUND", "not found")
		return
	}
	writeJSON(w, http.StatusOK, rs)
}

func (h *RuleHandler) Update(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_ID", "invalid id")
		return
	}
	rs, err := h.repo.GetByID(r.Context(), id)
	if err != nil {
		writeError(w, http.StatusNotFound, "RULE_SET_NOT_FOUND", "not found")
		return
	}
	if rs.IsActive {
		writeError(w, http.StatusConflict, "RULE_SET_ACTIVE", "cannot edit an active rule set — create a new draft")
		return
	}
	var body struct {
		Name     string          `json:"name"`
		Rules    json.RawMessage `json:"rules"`
		MaxScore float64         `json:"maxScore"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_BODY", err.Error())
		return
	}
	if body.Name != "" {
		rs.Name = body.Name
	}
	if body.Rules != nil {
		rs.Rules = body.Rules
	}
	if body.MaxScore > 0 {
		rs.MaxScore = body.MaxScore
	}
	if err := h.repo.Update(r.Context(), rs); err != nil {
		writeError(w, http.StatusInternalServerError, "UPDATE_FAILED", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, rs)
}

func (h *RuleHandler) Preview(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_ID", "invalid id")
		return
	}
	rs, err := h.repo.GetByID(r.Context(), id)
	if err != nil {
		writeError(w, http.StatusNotFound, "RULE_SET_NOT_FOUND", "not found")
		return
	}
	var body struct {
		Samples []struct {
			TokenID  string                 `json:"tokenId"`
			Metadata map[string]interface{} `json:"metadata"`
			JoinedAt string                 `json:"joinedAt"`
		} `json:"samples"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_BODY", err.Error())
		return
	}

	results := make([]map[string]interface{}, 0, len(body.Samples))
	for _, s := range body.Samples {
		joinedAt := time.Now()
		if s.JoinedAt != "" {
			if t, err := time.Parse(time.RFC3339, s.JoinedAt); err == nil {
				joinedAt = t
			}
		}
		out, _ := h.ev.Evaluate(rs, model.ScoreInput{
			Metadata: s.Metadata,
			JoinedAt: joinedAt,
		})
		results = append(results, map[string]interface{}{
			"tokenId":      s.TokenID,
			"score":        out.Score,
			"appliedRules": out.AppliedRules,
		})
	}
	writeJSON(w, http.StatusOK, results)
}

func (h *RuleHandler) Activate(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_ID", "invalid id")
		return
	}
	rs, err := h.repo.GetByID(r.Context(), id)
	if err != nil {
		writeError(w, http.StatusNotFound, "RULE_SET_NOT_FOUND", "not found")
		return
	}
	if err := h.repo.Activate(r.Context(), id, rs.TenantID, rs.QueueID, nil); err != nil {
		writeError(w, http.StatusInternalServerError, "ACTIVATE_FAILED", err.Error())
		return
	}
	h.cache.Invalidate(rs.TenantID)
	h.rdb.Publish(context.Background(), "priority:rules:"+rs.TenantID.String()+":reload", "1")
	writeJSON(w, http.StatusOK, map[string]string{"status": "activated"})
}

func (h *RuleHandler) GetAudit(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_ID", "invalid id")
		return
	}
	records, err := h.repo.ListAudit(r.Context(), id)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "AUDIT_FAILED", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, records)
}
