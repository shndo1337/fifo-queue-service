package queue

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
)

// newRouter поднимает сервис с товаром и роуты поверх него.
func newRouter(t *testing.T, slots int) (*http.ServeMux, *Service, string) {
	t.Helper()

	svc, productID := newService(t, slots, DefaultTTL)
	mux := http.NewServeMux()
	NewHandler(svc).RegisterRoutes(mux)
	return mux, svc, productID
}

func call(t *testing.T, mux *http.ServeMux, method, path, userID string) (int, map[string]any) {
	t.Helper()

	req := httptest.NewRequest(method, path, nil)
	if userID != "" {
		req.Header.Set(userHeader, userID)
	}
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	var body map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("%s %s: тело не разобралось как JSON (%v): %s", method, path, err, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json; charset=utf-8" {
		t.Errorf("%s %s: Content-Type %q", method, path, ct)
	}
	return rec.Code, body
}

// Фронт генерит типы из openapi.yaml, поэтому набор полей должен совпадать
// со схемой QueueStatus буквально.
func TestStatusResponseMatchesContract(t *testing.T) {
	mux, _, productID := newRouter(t, 1)

	code, body := call(t, mux, http.MethodGet, "/api/products/"+productID+"/queue/status", "user-a")
	if code != http.StatusOK {
		t.Fatalf("код %d, ожидался 200", code)
	}
	for _, field := range []string{"state", "position", "queue_length", "eta_seconds", "grant", "message", "next_action"} {
		if _, ok := body[field]; !ok {
			t.Errorf("в ответе нет поля %q", field)
		}
	}
	// Неактуальные поля приходят как null, а не пропадают: иначе на строгих
	// типах фронта они станут undefined.
	if body["position"] != nil {
		t.Errorf("position вне очереди: %v, ожидался null", body["position"])
	}
	if body["grant"] != nil {
		t.Errorf("grant без права: %v, ожидался null", body["grant"])
	}
	if body["state"] != string(StateNotInQueue) {
		t.Errorf("state: %v, ожидалось %s", body["state"], StateNotInQueue)
	}
}

// Путь пользователя целиком через HTTP.
func TestScenarioOverHTTP(t *testing.T) {
	mux, _, productID := newRouter(t, 1)
	queuePath := "/api/products/" + productID + "/queue"

	code, body := call(t, mux, http.MethodPost, queuePath, "user-a")
	if code != http.StatusOK {
		t.Fatalf("постановка в очередь: код %d", code)
	}
	if body["state"] != string(StateGranted) {
		t.Fatalf("первый пользователь: %v, ожидалось granted", body["state"])
	}
	grant, ok := body["grant"].(map[string]any)
	if !ok {
		t.Fatalf("право не пришло: %v", body["grant"])
	}
	for _, field := range []string{"token", "expires_at", "ttl_seconds"} {
		if _, ok := grant[field]; !ok {
			t.Errorf("в праве нет поля %q", field)
		}
	}

	// Второй встаёт в очередь и видит своё место.
	code, body = call(t, mux, http.MethodPost, queuePath, "user-b")
	if code != http.StatusOK {
		t.Fatalf("второй пользователь: код %d", code)
	}
	if body["state"] != string(StateWaiting) || body["position"] != float64(1) {
		t.Fatalf("второй: state=%v position=%v", body["state"], body["position"])
	}

	// Первый отказывается — право уходит второму.
	if code, _ = call(t, mux, http.MethodDelete, queuePath, "user-a"); code != http.StatusOK {
		t.Fatalf("отказ: код %d", code)
	}
	_, body = call(t, mux, http.MethodGet, queuePath+"/status", "user-b")
	if body["state"] != string(StateGranted) {
		t.Fatalf("после отказа второй: %v, ожидалось granted", body["state"])
	}
}

func TestUserHeaderRequired(t *testing.T) {
	mux, _, productID := newRouter(t, 1)

	for _, tc := range []struct{ method, path string }{
		{http.MethodPost, "/api/products/" + productID + "/queue"},
		{http.MethodDelete, "/api/products/" + productID + "/queue"},
		{http.MethodGet, "/api/products/" + productID + "/queue/status"},
	} {
		code, body := call(t, mux, tc.method, tc.path, "")
		if code != http.StatusUnauthorized {
			t.Errorf("%s %s без заголовка: код %d, ожидался 401", tc.method, tc.path, code)
		}
		if body["code"] == nil || body["message"] == nil {
			t.Errorf("%s %s: ответ не соответствует схеме Error: %v", tc.method, tc.path, body)
		}
	}
}

func TestHTTPStatusCodes(t *testing.T) {
	mux, svc, productID := newRouter(t, 1)
	ctx := context.Background()

	t.Run("несуществующий товар", func(t *testing.T) {
		code, body := call(t, mux, http.MethodPost, "/api/products/no-such/queue", "user-a")
		if code != http.StatusNotFound {
			t.Fatalf("код %d, ожидался 404", code)
		}
		if body["code"] != "product_not_found" {
			t.Errorf("code: %v", body["code"])
		}
	})

	t.Run("очередь выключена", func(t *testing.T) {
		if _, err := requirePool(t).Exec(ctx,
			`UPDATE products SET is_queue_enabled = FALSE WHERE id = $1`, productID); err != nil {
			t.Fatalf("выключение очереди: %v", err)
		}
		defer func() {
			if _, err := requirePool(t).Exec(ctx,
				`UPDATE products SET is_queue_enabled = TRUE WHERE id = $1`, productID); err != nil {
				t.Fatalf("возврат очереди: %v", err)
			}
		}()

		code, body := call(t, mux, http.MethodPost, "/api/products/"+productID+"/queue", "user-a")
		if code != http.StatusConflict {
			t.Fatalf("код %d, ожидался 409", code)
		}
		if body["code"] != "queue_disabled" {
			t.Errorf("code: %v", body["code"])
		}
	})

	t.Run("метрики", func(t *testing.T) {
		mustJoin(t, svc, "user-a", productID)
		code, body := call(t, mux, http.MethodGet, "/api/queue/metrics", "")
		if code != http.StatusOK {
			t.Fatalf("код %d, ожидался 200", code)
		}
		if body["oversells"] != float64(0) {
			t.Fatalf("оверселл: %v, допустим только 0", body["oversells"])
		}
		if body["active_grants"] != float64(1) {
			t.Errorf("активных прав: %v, ожидалось 1", body["active_grants"])
		}
	})
}

// Коды должны совпадать с openapi буквально: этой функцией пользуется ещё
// и чекаут из соседнего пакета.
func TestHTTPErrorCoversContract(t *testing.T) {
	cases := []struct {
		err    error
		status int
		code   string
	}{
		{ErrProductNotFound, http.StatusNotFound, "product_not_found"},
		{ErrQueueDisabled, http.StatusConflict, "queue_disabled"},
		{ErrNoActiveGrant, http.StatusForbidden, "no_active_grant"},
		{ErrGrantExpired, http.StatusForbidden, "grant_expired"},
		{ErrGrantConsumed, http.StatusForbidden, "grant_consumed"},
		{ErrGrantForbidden, http.StatusForbidden, "grant_forbidden"},
	}
	for _, tc := range cases {
		status, code, message, known := HTTPError(tc.err)
		if !known {
			t.Errorf("%v не опознана", tc.err)
		}
		if status != tc.status || code != tc.code {
			t.Errorf("%v: получено %d/%s, ожидалось %d/%s", tc.err, status, code, tc.status, tc.code)
		}
		if message == "" {
			t.Errorf("%v: пустое сообщение", tc.err)
		}
	}

	// Неизвестная ошибка не должна утекать подробностями наружу.
	status, code, _, known := HTTPError(errors.New("боль в соединении с базой: user=app host=10.0.0.5"))
	if known {
		t.Error("произвольная ошибка опознана как ошибка контракта")
	}
	if status != http.StatusInternalServerError || code != "internal_error" {
		t.Errorf("получено %d/%s, ожидалось 500/internal_error", status, code)
	}
}
