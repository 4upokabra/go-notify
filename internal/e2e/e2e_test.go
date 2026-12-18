//go:build integration

// Package e2e runs the consumer against real Kafka and Postgres containers and
// a webhook receiver: events in, signed HTTP calls out, each exactly once.
package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/testcontainers/testcontainers-go"
	tckafka "github.com/testcontainers/testcontainers-go/modules/kafka"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/4upokabra/go-notify/internal/consumer"
	"github.com/4upokabra/go-notify/internal/domain"
	"github.com/4upokabra/go-notify/internal/notify"
	"github.com/4upokabra/go-notify/internal/retry"
	"github.com/4upokabra/go-notify/internal/sender"
	"github.com/4upokabra/go-notify/internal/store"
)

func TestEventsBecomeWebhookCallsExactlyOnce(t *testing.T) {
	ctx := context.Background()

	pgC, err := postgres.Run(ctx, "postgres:16-alpine",
		postgres.WithDatabase("notify"), postgres.WithUsername("notify"), postgres.WithPassword("notify"),
		testcontainers.WithWaitStrategy(wait.ForLog("database system is ready to accept connections").
			WithOccurrence(2).WithStartupTimeout(60*time.Second)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pgC.Terminate(context.Background()) })
	dsn, _ := pgC.ConnectionString(ctx, "sslmode=disable")
	if err := store.Migrate(ctx, dsn); err != nil {
		t.Fatal(err)
	}
	pg, err := store.NewPostgres(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pg.Close)

	kafkaC, err := tckafka.Run(ctx, "confluentinc/confluent-local:7.5.0", tckafka.WithClusterID("go-notify-test"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = kafkaC.Terminate(context.Background()) })
	brokers, err := kafkaC.Brokers(ctx)
	if err != nil {
		t.Fatal(err)
	}

	// Webhook receiver: counts calls per idempotency key, fails every 4th call once.
	var mu sync.Mutex
	calls := map[string]int{}
	total := 0
	hook := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if r.Header.Get("X-Signature") != sender.Sign("secret", body) {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		total++
		if total%4 == 0 {
			w.WriteHeader(http.StatusServiceUnavailable) // retried by the service
			return
		}
		calls[r.Header.Get("Idempotency-Key")]++
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(hook.Close)

	for i := range 3 {
		_, err := pg.CreateSubscription(ctx, domain.Subscription{
			UserID: fmt.Sprint("u", i), VideoID: "v1", Channel: domain.ChannelWebhook, Target: hook.URL,
		})
		if err != nil {
			t.Fatal(err)
		}
	}

	const topic = "events"
	writer := &kafka.Writer{Addr: kafka.TCP(brokers...), Topic: topic, AllowAutoTopicCreation: true, Balancer: &kafka.Hash{}}
	t.Cleanup(func() { writer.Close() })
	var msgs []kafka.Message
	for i := range 20 {
		value, _ := json.Marshal(domain.Event{EventID: fmt.Sprint("e", i), EventType: "view", VideoID: "v1"})
		msgs = append(msgs, kafka.Message{Key: []byte("v1"), Value: value})
	}
	msgs = append(msgs, msgs[:5]...) // the producer retried: 5 duplicates
	for attempt := 0; ; attempt++ {  // the topic is created on first write
		if err = writer.WriteMessages(ctx, msgs...); err == nil || attempt == 10 {
			break
		}
		time.Sleep(time.Second)
	}
	if err != nil {
		t.Fatal(err)
	}

	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	dlq := consumer.NewKafkaDLQ(brokers, "events.dlq")
	t.Cleanup(func() { dlq.Close() })
	policy := retry.Policy{MaxAttempts: 5, Base: 10 * time.Millisecond, Max: 100 * time.Millisecond}
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: brokers, GroupID: "e2e", Topic: topic, StartOffset: kafka.FirstOffset, MaxWait: 200 * time.Millisecond,
	})
	cons := &consumer.Consumer{
		Reader: reader,
		Handler: &notify.Processor{
			Store: pg, Sender: sender.Webhook{Client: hook.Client(), Secret: "secret"},
			DLQ: dlq, Policy: policy, SendTimeout: time.Second, Parallel: 3, Log: log,
		},
		DLQ: dlq, Workers: 2, Backoff: policy, Grace: time.Second, Log: log,
	}
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error)
	go func() { done <- cons.Run(runCtx) }()

	deadline := time.Now().Add(60 * time.Second)
	for {
		mu.Lock()
		n := len(calls)
		mu.Unlock()
		if n == 60 { // 20 events x 3 subscribers
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("got %d distinct deliveries, want 60", n)
		}
		time.Sleep(200 * time.Millisecond)
	}
	time.Sleep(time.Second) // give duplicates a chance to show up
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}

	mu.Lock()
	defer mu.Unlock()
	for key, n := range calls {
		if n != 1 {
			t.Errorf("%s delivered %d times", key, n)
		}
	}
}
