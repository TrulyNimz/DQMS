package handler

import (
	"encoding/json"
	"net/http"

	"github.com/dqms/tenant-config-service/internal/model"
	"github.com/dqms/tenant-config-service/internal/repository"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
)

type TenantHandler struct {
	tenants  *repository.TenantRepository
	branches *repository.BranchRepository
}

func NewTenantHandler(tenants *repository.TenantRepository, branches *repository.BranchRepository) *TenantHandler {
	return &TenantHandler{tenants: tenants, branches: branches}
}

// GET /v1/admin/tenants
func (h *TenantHandler) ListTenants(w http.ResponseWriter, r *http.Request) {
	tenants, err := h.tenants.List(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, "DB_ERROR", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, tenants)
}

// GET /v1/admin/tenants/{tenantId}
func (h *TenantHandler) GetTenant(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(chi.URLParam(r, "tenantId"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_ID", "invalid tenant ID")
		return
	}
	tenant, err := h.tenants.Get(r.Context(), id)
	if err != nil {
		writeError(w, http.StatusNotFound, "NOT_FOUND", "tenant not found")
		return
	}
	writeJSON(w, http.StatusOK, tenant)
}

// POST /v1/admin/tenants
func (h *TenantHandler) CreateTenant(w http.ResponseWriter, r *http.Request) {
	var req model.CreateTenantRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_REQUEST", err.Error())
		return
	}
	if req.Name == "" || req.Vertical == "" {
		writeError(w, http.StatusBadRequest, "MISSING_FIELDS", "name and vertical required")
		return
	}

	tenant, err := h.tenants.Create(r.Context(), &req)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "DB_ERROR", err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, tenant)
}

// PUT /v1/admin/tenants/{tenantId}
func (h *TenantHandler) UpdateTenant(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(chi.URLParam(r, "tenantId"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_ID", "invalid tenant ID")
		return
	}
	var req struct {
		Name   string          `json:"name"`
		Config json.RawMessage `json:"config"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_REQUEST", err.Error())
		return
	}
	tenant, err := h.tenants.Update(r.Context(), id, req.Name, req.Config)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "DB_ERROR", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, tenant)
}

// DELETE /v1/admin/tenants/{tenantId}
func (h *TenantHandler) DeleteTenant(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(chi.URLParam(r, "tenantId"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_ID", "invalid tenant ID")
		return
	}
	if err := h.tenants.Delete(r.Context(), id); err != nil {
		writeError(w, http.StatusInternalServerError, "DB_ERROR", err.Error())
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// GET /v1/admin/tenants/{tenantId}/branches
func (h *TenantHandler) ListBranches(w http.ResponseWriter, r *http.Request) {
	tenantID, err := uuid.Parse(chi.URLParam(r, "tenantId"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_ID", "invalid tenant ID")
		return
	}
	branches, err := h.branches.ListByTenant(r.Context(), tenantID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "DB_ERROR", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, branches)
}

// POST /v1/admin/tenants/{tenantId}/branches
func (h *TenantHandler) CreateBranch(w http.ResponseWriter, r *http.Request) {
	tenantID, err := uuid.Parse(chi.URLParam(r, "tenantId"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_ID", "invalid tenant ID")
		return
	}
	var req model.CreateBranchRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_REQUEST", err.Error())
		return
	}
	if req.Name == "" {
		writeError(w, http.StatusBadRequest, "MISSING_FIELDS", "name required")
		return
	}
	branch, err := h.branches.Create(r.Context(), tenantID, &req)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "DB_ERROR", err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, branch)
}

// DELETE /v1/admin/branches/{branchId}
func (h *TenantHandler) DeleteBranch(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(chi.URLParam(r, "branchId"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_ID", "invalid branch ID")
		return
	}
	if err := h.branches.Delete(r.Context(), id); err != nil {
		writeError(w, http.StatusInternalServerError, "DB_ERROR", err.Error())
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
