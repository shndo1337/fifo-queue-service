package queue

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
)

const userHeader = "X-User-Id"

type Handler struct {
	svc *Service
}

func NewHandler(svc *Service) *Handler {
	return &Handler{svc: svc}
}

func (h *Handler) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("POST /api/products/{id}/queue", h.join)
	mux.HandleFunc("DELETE /api/products/{id}/queue", h.leave)
	mux.HandleFunc("GET /api/products/{id}/queue/status", h.status)

	mux.HandleFunc("GET /api/queue/metrics", h.metrics)
}

func (h *Handler) join(w http.ResponseWriter, r *http.Request) {
	userID, ok := requireUser(w, r)
	if !ok {
		return
	}
	st, err := h.svc.Join(r.Context(), userID, r.PathValue("id"))
	if err != nil {
		writeQueueError(w, r, err)
		return
	}
	writeJSON(w, r, http.StatusOK, st)
}

func (h *Handler) leave(w http.ResponseWriter, r *http.Request) {
	userID, ok := requireUser(w, r)
	if !ok {
		return
	}
	st, err := h.svc.Leave(r.Context(), userID, r.PathValue("id"))
	if err != nil {
		writeQueueError(w, r, err)
		return
	}
	writeJSON(w, r, http.StatusOK, st)
}

func (h *Handler) status(w http.ResponseWriter, r *http.Request) {
	userID, ok := requireUser(w, r)
	if !ok {
		return
	}
	st, err := h.svc.Status(r.Context(), userID, r.PathValue("id"))
	if err != nil {
		writeQueueError(w, r, err)
		return
	}
	writeJSON(w, r, http.StatusOK, st)
}

func (h *Handler) metrics(w http.ResponseWriter, r *http.Request) {
	m, err := h.svc.Metrics(r.Context())
	if err != nil {
		writeQueueError(w, r, err)
		return
	}
	writeJSON(w, r, http.StatusOK, m)
}

func requireUser(w http.ResponseWriter, r *http.Request) (string, bool) {
	userID := r.Header.Get(userHeader)
	if userID == "" {
		writeError(w, r, http.StatusUnauthorized, "user_required", "Не указан пользователь")
		return "", false
	}
	return userID, true
}

func HTTPError(err error) (status int, code, message string, ok bool) {
	switch {
	case errors.Is(err, ErrProductNotFound):
		return http.StatusNotFound, "product_not_found", "Товар не найден", true
	case errors.Is(err, ErrQueueDisabled):
		return http.StatusConflict, "queue_disabled", "Для этого товара очередь не используется", true
	case errors.Is(err, ErrNoActiveGrant):
		return http.StatusForbidden, "no_active_grant", "Нет активного права на покупку", true
	case errors.Is(err, ErrGrantExpired):
		return http.StatusForbidden, "grant_expired", "Время на оформление истекло", true
	case errors.Is(err, ErrGrantConsumed):
		return http.StatusForbidden, "grant_consumed", "Право уже использовано", true
	case errors.Is(err, ErrGrantForbidden):
		return http.StatusForbidden, "grant_forbidden", "Право принадлежит другому пользователю", true
	default:
		return http.StatusInternalServerError, "internal_error", "Что-то пошло не так, попробуйте ещё раз", false
	}
}

func writeQueueError(w http.ResponseWriter, r *http.Request, err error) {
	status, code, message, known := HTTPError(err)
	if !known {
		slog.ErrorContext(r.Context(), "queue request failed",
			slog.String("path", r.URL.Path), slog.Any("error", err))
	}
	writeError(w, r, status, code, message)
}

type errorBody struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func writeError(w http.ResponseWriter, r *http.Request, status int, code, message string) {
	writeJSON(w, r, status, errorBody{Code: code, Message: message})
}

func writeJSON(w http.ResponseWriter, r *http.Request, status int, body any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(body); err != nil {

		slog.ErrorContext(r.Context(), "write response failed",
			slog.String("path", r.URL.Path), slog.Any("error", err))
	}
}
