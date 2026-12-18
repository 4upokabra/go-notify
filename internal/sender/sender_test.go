package sender

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/4upokabra/go-notify/internal/domain"
	"github.com/4upokabra/go-notify/internal/retry"
)

func message(channel domain.Channel, target string) Message {
	return Message{
		Subscription: domain.Subscription{ID: "sub-1", Channel: channel, Target: target},
		Event:        domain.Event{EventID: "ev-1", EventType: "view", VideoID: "v1", Source: "s"},
	}
}

func TestTelegramSendsMessage(t *testing.T) {
	var got map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/botTOKEN/sendMessage" {
			t.Errorf("path %s", r.URL.Path)
		}
		_ = json.NewDecoder(r.Body).Decode(&got)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	tg := Telegram{Client: srv.Client(), BaseURL: srv.URL, Token: "TOKEN"}
	if err := tg.Send(context.Background(), message(domain.ChannelTelegram, "12345")); err != nil {
		t.Fatal(err)
	}
	if got["chat_id"] != float64(12345) || got["text"] == "" {
		t.Fatalf("payload %v", got)
	}
}

func TestStatusClassification(t *testing.T) {
	cases := map[int]string{200: "ok", 429: "retry", 503: "retry", 408: "retry", 400: "permanent", 403: "permanent"}
	for status, want := range cases {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(status) }))
		err := Webhook{Client: srv.Client(), Secret: "s"}.Send(context.Background(), message(domain.ChannelWebhook, srv.URL))
		srv.Close()
		got := "ok"
		if err != nil {
			got = "retry"
			if retry.IsPermanent(err) {
				got = "permanent"
			}
		}
		if got != want {
			t.Errorf("HTTP %d: got %s, want %s", status, got, want)
		}
	}
}

func TestWebhookIsSigned(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if r.Header.Get("X-Signature") != Sign("secret", body) {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if r.Header.Get("Idempotency-Key") != "ev-1:sub-1" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()
	if err := (Webhook{Client: srv.Client(), Secret: "secret"}).Send(context.Background(), message(domain.ChannelWebhook, srv.URL)); err != nil {
		t.Fatal(err)
	}
}

func TestBadTargetsArePermanent(t *testing.T) {
	tg := Telegram{Client: http.DefaultClient, BaseURL: "http://unused", Token: "t"}
	if err := tg.Send(context.Background(), message(domain.ChannelTelegram, "@name")); !retry.IsPermanent(err) {
		t.Fatalf("got %v", err)
	}
	if err := (Telegram{}).Send(context.Background(), message(domain.ChannelTelegram, "1")); !retry.IsPermanent(err) {
		t.Fatalf("missing token: %v", err)
	}
	if err := (Router{}).Send(context.Background(), message("sms", "x")); !retry.IsPermanent(err) {
		t.Fatalf("unknown channel: %v", err)
	}
}

func BenchmarkSign(b *testing.B) {
	body := []byte(`{"subscription_id":"0b6c","event_id":"7f6c","event_type":"view","video_id":"v42","text":"hello"}`)
	for range b.N {
		_ = Sign("secret", body)
	}
}
