package handler

import (
	"context"
	"net/http"
	"time"

	"Library-Management-Backend/internal/response"
)

// Health is a shallow liveness check — always 200 while the process is
// up, deliberately without touching the database, so a transient DB
// hiccup doesn't get an otherwise-healthy process killed by an
// orchestrator's liveness probe.
func (h *Handler) Health(w http.ResponseWriter, r *http.Request) {
	response.JSON(w, requestID(r), map[string]any{
		"status": "healthy",
		"uptime": time.Since(h.startedAt).String(),
	})
}

// Readiness actually checks the database is reachable — this is the one
// an orchestrator's readiness probe (or a load balancer health check)
// should use to decide whether to send traffic to this instance.
func (h *Handler) Readiness(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()

	if err := h.db.PingContext(ctx); err != nil {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":{"code":"not_ready","message":"database unreachable"}}`))
		return
	}
	response.JSON(w, requestID(r), map[string]string{"status": "ready"})
}
