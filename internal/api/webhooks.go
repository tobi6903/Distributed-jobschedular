package api

import (
	"context"
	"errors"
	"net/http"
	"strconv"

	"github.com/vasistamagam/distributed-jobscheduler/internal/outbox"
)

// WebhookStore is the webhook persistence the API needs (consumer-defined, like the other stores).
type WebhookStore interface {
	Create(ctx context.Context, tenantID, url string, events []string) (outbox.Endpoint, error)
	Get(ctx context.Context, tenantID, id string) (outbox.Endpoint, error)
	List(ctx context.Context, tenantID string) ([]outbox.Endpoint, error)
	SetEnabled(ctx context.Context, tenantID, id string, enabled bool) (outbox.Endpoint, error)
	Delete(ctx context.Context, tenantID, id string) error
	Deliveries(ctx context.Context, tenantID, endpointID, status string, limit int) ([]outbox.Delivery, error)
	Redrive(ctx context.Context, tenantID, endpointID string) (int64, error)
}

func (s *Server) registerWebhookRoutes() {
	s.route("POST /webhooks", s.authed(s.createWebhook))
	s.route("GET /webhooks", s.authed(s.listWebhooks))
	s.route("GET /webhooks/{id}", s.authed(s.getWebhook))
	s.route("PATCH /webhooks/{id}", s.authed(s.patchWebhook))
	s.route("DELETE /webhooks/{id}", s.authed(s.deleteWebhook))
	s.route("GET /webhooks/{id}/deliveries", s.authed(s.webhookDeliveries))
	s.route("POST /webhooks/{id}/redrive", s.authed(s.redriveWebhook))
}

func (s *Server) createWebhook(w http.ResponseWriter, r *http.Request) {
	var req struct {
		URL    string   `json:"url"`
		Events []string `json:"events"`
	}
	if err := decode(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	ep, err := s.d.Webhooks.Create(r.Context(), tenantFrom(r.Context()), req.URL, req.Events)
	s.respondWebhook(w, ep, err, http.StatusCreated)
}

func (s *Server) listWebhooks(w http.ResponseWriter, r *http.Request) {
	list, err := s.d.Webhooks.List(r.Context(), tenantFrom(r.Context()))
	if err != nil {
		s.d.Logger.Error("list webhooks failed", "err", err)
		writeError(w, http.StatusServiceUnavailable, "internal error")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"webhooks": list})
}

func (s *Server) getWebhook(w http.ResponseWriter, r *http.Request) {
	ep, err := s.d.Webhooks.Get(r.Context(), tenantFrom(r.Context()), r.PathValue("id"))
	s.respondWebhook(w, ep, err, http.StatusOK)
}

func (s *Server) patchWebhook(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Enabled *bool `json:"enabled"`
	}
	if err := decode(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if req.Enabled == nil {
		writeError(w, http.StatusBadRequest, "enabled is required")
		return
	}
	ep, err := s.d.Webhooks.SetEnabled(r.Context(), tenantFrom(r.Context()), r.PathValue("id"), *req.Enabled)
	s.respondWebhook(w, ep, err, http.StatusOK)
}

func (s *Server) deleteWebhook(w http.ResponseWriter, r *http.Request) {
	err := s.d.Webhooks.Delete(r.Context(), tenantFrom(r.Context()), r.PathValue("id"))
	switch {
	case errors.Is(err, outbox.ErrNotFound):
		writeError(w, http.StatusNotFound, "webhook not found")
	case err != nil:
		s.d.Logger.Error("delete webhook failed", "err", err)
		writeError(w, http.StatusServiceUnavailable, "internal error")
	default:
		w.WriteHeader(http.StatusNoContent)
	}
}

func (s *Server) webhookDeliveries(w http.ResponseWriter, r *http.Request) {
	status := r.URL.Query().Get("status")
	switch status {
	case "", "pending", "delivered", "dead":
	default:
		writeError(w, http.StatusBadRequest, "status must be pending, delivered or dead")
		return
	}
	limit := 0
	if v := r.URL.Query().Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > 200 {
			writeError(w, http.StatusBadRequest, "limit must be between 1 and 200")
			return
		}
		limit = n
	}
	list, err := s.d.Webhooks.Deliveries(r.Context(), tenantFrom(r.Context()), r.PathValue("id"), status, limit)
	switch {
	case errors.Is(err, outbox.ErrNotFound):
		writeError(w, http.StatusNotFound, "webhook not found")
	case err != nil:
		s.d.Logger.Error("list deliveries failed", "err", err)
		writeError(w, http.StatusServiceUnavailable, "internal error")
	default:
		writeJSON(w, http.StatusOK, map[string]any{"deliveries": list})
	}
}

func (s *Server) redriveWebhook(w http.ResponseWriter, r *http.Request) {
	n, err := s.d.Webhooks.Redrive(r.Context(), tenantFrom(r.Context()), r.PathValue("id"))
	switch {
	case errors.Is(err, outbox.ErrNotFound):
		writeError(w, http.StatusNotFound, "webhook not found")
	case err != nil:
		s.d.Logger.Error("redrive failed", "err", err)
		writeError(w, http.StatusServiceUnavailable, "internal error")
	default:
		writeJSON(w, http.StatusOK, map[string]any{"redriven": n})
	}
}

func (s *Server) respondWebhook(w http.ResponseWriter, ep outbox.Endpoint, err error, okStatus int) {
	switch {
	case errors.Is(err, outbox.ErrInvalid):
		writeError(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, outbox.ErrLimit):
		writeError(w, http.StatusConflict, "webhook endpoint limit reached ("+strconv.Itoa(outbox.MaxEndpoints)+" per tenant)")
	case errors.Is(err, outbox.ErrNotFound):
		writeError(w, http.StatusNotFound, "webhook not found")
	case err != nil:
		s.d.Logger.Error("webhook request failed", "err", err)
		writeError(w, http.StatusServiceUnavailable, "internal error")
	default:
		writeJSON(w, okStatus, ep)
	}
}
