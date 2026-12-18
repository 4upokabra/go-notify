// Package httpapi is the REST API for subscriptions, plus health and metrics.
package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/4upokabra/go-notify/internal/domain"
	"github.com/4upokabra/go-notify/internal/subscription"
	"github.com/4upokabra/go-notify/internal/telemetry"
)

type API struct {
	svc   *subscription.Service
	ready func(context.Context) error
	log   *slog.Logger
}

func NewRouter(svc *subscription.Service, ready func(context.Context) error, log *slog.Logger) http.Handler {
	api := &API{svc: svc, ready: ready, log: log}
	r := chi.NewRouter()
	r.Use(middleware.RequestID, middleware.Recoverer, countRequests)

	// Liveness: the process is up. Readiness: it can do its job (database
	// reachable). Kubernetes restarts on the first, stops routing on the second.
	r.Get("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	r.Get("/readyz", api.readyz)
	r.Handle("/metrics", promhttp.Handler())

	r.Route("/v1/subscriptions", func(r chi.Router) {
		r.Post("/", api.create)
		r.Get("/", api.list)
		r.Get("/{id}", api.get)
		r.Patch("/{id}", api.update)
		r.Delete("/{id}", api.delete)
	})
	return r
}

func countRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ww := middleware.NewWrapResponseWriter(w, r.ProtoMajor)
		next.ServeHTTP(ww, r)
		route := chi.RouteContext(r.Context()).RoutePattern() // "/v1/subscriptions/{id}", not the raw path
		telemetry.HTTPRequests.WithLabelValues(r.Method, route, strconv.Itoa(ww.Status())).Inc()
	})
}

func (a *API) readyz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := a.ready(ctx); err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "not ready", "error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func (a *API) fail(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, domain.ErrInvalid):
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
	case errors.Is(err, domain.ErrNotFound):
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "not found"})
	default:
		a.log.Error("request failed", "error", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal error"})
	}
}

func decode(r *http.Request, into any) error {
	dec := json.NewDecoder(http.MaxBytesReader(nil, r.Body, 64<<10))
	dec.DisallowUnknownFields()
	if err := dec.Decode(into); err != nil {
		return errors.Join(domain.ErrInvalid, err)
	}
	return nil
}

func (a *API) create(w http.ResponseWriter, r *http.Request) {
	var in subscription.CreateInput
	if err := decode(r, &in); err != nil {
		a.fail(w, err)
		return
	}
	sub, err := a.svc.Create(r.Context(), in)
	if err != nil {
		a.fail(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, sub)
}

func (a *API) get(w http.ResponseWriter, r *http.Request) {
	sub, err := a.svc.Get(r.Context(), chi.URLParam(r, "id"))
	if err != nil {
		a.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, sub)
}

func (a *API) list(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	size, _ := strconv.Atoi(q.Get("page_size"))
	items, next, err := a.svc.List(r.Context(), q.Get("user_id"), size, q.Get("page_token"))
	if err != nil {
		a.fail(w, err)
		return
	}
	if items == nil {
		items = []domain.Subscription{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"subscriptions": items, "next_page_token": next})
}

func (a *API) update(w http.ResponseWriter, r *http.Request) {
	var in struct {
		EventTypes []string `json:"event_types"`
		Target     string   `json:"target"`
	}
	if err := decode(r, &in); err != nil {
		a.fail(w, err)
		return
	}
	sub, err := a.svc.Update(r.Context(), chi.URLParam(r, "id"), in.EventTypes, in.Target)
	if err != nil {
		a.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, sub)
}

func (a *API) delete(w http.ResponseWriter, r *http.Request) {
	if err := a.svc.Delete(r.Context(), chi.URLParam(r, "id")); err != nil {
		a.fail(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
