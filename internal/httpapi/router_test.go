package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/4upokabra/go-notify/internal/domain"
	"github.com/4upokabra/go-notify/internal/store/memstore"
	"github.com/4upokabra/go-notify/internal/subscription"
)

func newServer(t *testing.T, ready func(context.Context) error) *httptest.Server {
	t.Helper()
	svc := subscription.NewService(memstore.New())
	srv := httptest.NewServer(NewRouter(svc, ready, slog.New(slog.NewTextHandler(io.Discard, nil))))
	t.Cleanup(srv.Close)
	return srv
}

func do(t *testing.T, method, url, body string) (int, map[string]any) {
	t.Helper()
	req, _ := http.NewRequest(method, url, strings.NewReader(body))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

func TestSubscriptionLifecycle(t *testing.T) {
	srv := newServer(t, func(context.Context) error { return nil })
	base := srv.URL + "/v1/subscriptions"

	status, created := do(t, http.MethodPost, base,
		`{"user_id":"u1","video_id":"v42","event_types":["view"],"channel":"telegram","target":"12345"}`)
	if status != http.StatusCreated {
		t.Fatalf("create: %d %v", status, created)
	}
	id := created["id"].(string)

	if status, got := do(t, http.MethodGet, base+"/"+id, ""); status != 200 || got["video_id"] != "v42" {
		t.Fatalf("get: %d %v", status, got)
	}
	if status, got := do(t, http.MethodPatch, base+"/"+id, `{"event_types":["click"]}`); status != 200 || got["target"] != "12345" {
		t.Fatalf("update: %d %v", status, got)
	}
	status, list := do(t, http.MethodGet, base+"?user_id=u1", "")
	if status != 200 || len(list["subscriptions"].([]any)) != 1 {
		t.Fatalf("list: %d %v", status, list)
	}
	if status, _ := do(t, http.MethodDelete, base+"/"+id, ""); status != http.StatusNoContent {
		t.Fatalf("delete: %d", status)
	}
	if status, _ := do(t, http.MethodGet, base+"/"+id, ""); status != http.StatusNotFound {
		t.Fatalf("get after delete: %d", status)
	}
}

func TestBadRequests(t *testing.T) {
	srv := newServer(t, func(context.Context) error { return nil })
	base := srv.URL + "/v1/subscriptions"
	cases := []struct{ method, url, body string }{
		{http.MethodPost, base, `{"user_id":"u1"`},                                                         // broken JSON
		{http.MethodPost, base, `{"user_id":"u1","video_id":"v","channel":"fax","target":"1"}`},            // channel
		{http.MethodPost, base, `{"user_id":"u1","video_id":"v","channel":"telegram","target":"1","x":1}`}, // unknown field
		{http.MethodGet, base, ""}, // no user_id
	}
	for _, c := range cases {
		if status, _ := do(t, c.method, c.url, c.body); status != http.StatusBadRequest {
			t.Errorf("%s %s %s: %d, want 400", c.method, c.url, c.body, status)
		}
	}
}

func TestHealthReadinessAndMetrics(t *testing.T) {
	var down error
	srv := newServer(t, func(context.Context) error { return down })
	if status, _ := do(t, http.MethodGet, srv.URL+"/healthz", ""); status != 200 {
		t.Fatal("healthz")
	}
	if status, _ := do(t, http.MethodGet, srv.URL+"/readyz", ""); status != 200 {
		t.Fatal("readyz")
	}
	down = errors.New("db down")
	if status, _ := do(t, http.MethodGet, srv.URL+"/readyz", ""); status != http.StatusServiceUnavailable {
		t.Fatal("readyz must fail without the database")
	}
	resp, err := http.Get(srv.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if !strings.Contains(string(body), "notify_http_requests_total") {
		t.Fatal("metrics missing")
	}
}

var _ = domain.ErrNotFound
