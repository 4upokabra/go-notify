package notify

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/4upokabra/go-notify/internal/domain"
	"github.com/4upokabra/go-notify/internal/retry"
	"github.com/4upokabra/go-notify/internal/sender"
	"github.com/4upokabra/go-notify/internal/store/memstore"
)

type fakeSender struct {
	mu    sync.Mutex
	calls map[string]int
	// fail returns the error for a call (nil: success)
	fail func(target string, call int) error
}

func (f *fakeSender) Send(_ context.Context, msg sender.Message) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.calls == nil {
		f.calls = map[string]int{}
	}
	f.calls[msg.Subscription.Target]++
	if f.fail != nil {
		return f.fail(msg.Subscription.Target, f.calls[msg.Subscription.Target])
	}
	return nil
}

type fakeDLQ struct {
	mu   sync.Mutex
	keys []string
	err  error
}

func (d *fakeDLQ) Publish(_ context.Context, key string, _ []byte, _ map[string]string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.err != nil {
		return d.err
	}
	d.keys = append(d.keys, key)
	return nil
}

func setup(t *testing.T, snd *fakeSender) (*Processor, *memstore.Store, *fakeDLQ, map[string]domain.Subscription) {
	t.Helper()
	st := memstore.New()
	ctx := context.Background()
	subs := map[string]domain.Subscription{}
	for _, s := range []domain.Subscription{
		{UserID: "u1", VideoID: "v1", Channel: domain.ChannelWebhook, Target: "a"},
		{UserID: "u2", VideoID: "v1", Channel: domain.ChannelWebhook, Target: "b", EventTypes: []string{"view"}},
		{UserID: "u3", VideoID: "v1", Channel: domain.ChannelWebhook, Target: "c", EventTypes: []string{"click"}},
		{UserID: "u4", VideoID: "v2", Channel: domain.ChannelWebhook, Target: "d"},
	} {
		created, err := st.CreateSubscription(ctx, s)
		if err != nil {
			t.Fatal(err)
		}
		subs[s.Target] = created
	}
	dlq := &fakeDLQ{}
	p := &Processor{
		Store: st, Sender: snd, DLQ: dlq, Parallel: 4,
		Policy:      retry.Policy{MaxAttempts: 3, Base: time.Millisecond, Max: 2 * time.Millisecond},
		SendTimeout: time.Second,
		Log:         slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	return p, st, dlq, subs
}

var view = domain.Event{EventID: "e1", EventType: "view", VideoID: "v1", Source: "s"}

func TestNotifiesMatchingSubscriptionsOnly(t *testing.T) {
	snd := &fakeSender{}
	p, st, _, subs := setup(t, snd)

	if err := p.Handle(context.Background(), view); err != nil {
		t.Fatal(err)
	}
	if snd.calls["a"] != 1 || snd.calls["b"] != 1 || snd.calls["c"] != 0 || snd.calls["d"] != 0 {
		t.Fatalf("calls %v", snd.calls)
	}
	if status, _, _ := st.Status("e1", subs["a"].ID); status != domain.StatusSent {
		t.Fatalf("status %s", status)
	}
}

func TestRedeliveredEventIsNotSentTwice(t *testing.T) {
	snd := &fakeSender{}
	p, _, _, _ := setup(t, snd)
	for range 3 { // Kafka delivered the same message three times
		if err := p.Handle(context.Background(), view); err != nil {
			t.Fatal(err)
		}
	}
	if snd.calls["a"] != 1 || snd.calls["b"] != 1 {
		t.Fatalf("calls %v", snd.calls)
	}
}

func TestRetriesTransientErrors(t *testing.T) {
	snd := &fakeSender{fail: func(_ string, call int) error {
		if call < 3 {
			return errors.New("HTTP 503")
		}
		return nil
	}}
	p, st, dlq, subs := setup(t, snd)
	if err := p.Handle(context.Background(), view); err != nil {
		t.Fatal(err)
	}
	status, attempts, _ := st.Status("e1", subs["a"].ID)
	if status != domain.StatusSent || attempts != 3 || len(dlq.keys) != 0 {
		t.Fatalf("status=%s attempts=%d dlq=%v", status, attempts, dlq.keys)
	}
}

func TestPermanentFailureGoesToDLQ(t *testing.T) {
	snd := &fakeSender{fail: func(target string, _ int) error {
		if target == "a" {
			return retry.Permanent{Err: errors.New("HTTP 404")}
		}
		return nil
	}}
	p, st, dlq, subs := setup(t, snd)
	if err := p.Handle(context.Background(), view); err != nil {
		t.Fatal(err)
	}
	status, attempts, _ := st.Status("e1", subs["a"].ID)
	if status != domain.StatusFailed || attempts != 1 || snd.calls["a"] != 1 {
		t.Fatalf("status=%s attempts=%d calls=%d", status, attempts, snd.calls["a"])
	}
	if len(dlq.keys) != 1 || dlq.keys[0] != "e1" {
		t.Fatalf("dlq %v", dlq.keys)
	}
	// a failed notification is not retried on redelivery either
	_ = p.Handle(context.Background(), view)
	if snd.calls["a"] != 1 {
		t.Fatalf("resent a failed notification: %d calls", snd.calls["a"])
	}
}

func TestDatabaseErrorIsReturnedSoTheMessageIsNotCommitted(t *testing.T) {
	p, st, _, _ := setup(t, &fakeSender{})
	st.FailWith = errors.New("connection refused")
	if err := p.Handle(context.Background(), view); err == nil {
		t.Fatal("want an error")
	}
}

func TestDLQOutageKeepsTheNotificationPending(t *testing.T) {
	snd := &fakeSender{fail: func(string, int) error { return retry.Permanent{Err: errors.New("410")} }}
	p, st, dlq, subs := setup(t, snd)
	dlq.err = errors.New("kafka down")
	if err := p.Handle(context.Background(), view); err == nil {
		t.Fatal("want an error: the dead letter was not stored")
	}
	if status, _, _ := st.Status("e1", subs["a"].ID); status != domain.StatusPending {
		t.Fatalf("status %s, want pending (retried on redelivery)", status)
	}
}

func BenchmarkHandle(b *testing.B) {
	st := memstore.New()
	ctx := context.Background()
	for i := range 10 { // 10 subscribers per video
		_, _ = st.CreateSubscription(ctx, domain.Subscription{
			UserID: fmt.Sprint(i), VideoID: "v1", Channel: domain.ChannelWebhook, Target: fmt.Sprint(i),
		})
	}
	p := &Processor{
		Store: st, Sender: &fakeSender{}, DLQ: &fakeDLQ{}, Parallel: 4,
		Policy:      retry.Policy{MaxAttempts: 3, Base: time.Millisecond, Max: time.Millisecond},
		SendTimeout: time.Second, Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	b.ResetTimer()
	for i := range b.N {
		ev := domain.Event{EventID: fmt.Sprint(i), EventType: "view", VideoID: "v1"}
		if err := p.Handle(ctx, ev); err != nil {
			b.Fatal(err)
		}
	}
}
