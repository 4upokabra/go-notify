package consumer

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"

	"github.com/4upokabra/go-notify/internal/domain"
	"github.com/4upokabra/go-notify/internal/retry"
)

// fakeReader serves a fixed list of messages, then blocks until ctx is done.
type fakeReader struct {
	mu        sync.Mutex
	messages  []kafka.Message
	next      int
	committed []kafka.Message
	closed    bool
}

func (r *fakeReader) FetchMessage(ctx context.Context) (kafka.Message, error) {
	r.mu.Lock()
	if r.next < len(r.messages) {
		msg := r.messages[r.next]
		r.next++
		r.mu.Unlock()
		return msg, nil
	}
	r.mu.Unlock()
	<-ctx.Done()
	return kafka.Message{}, ctx.Err()
}

func (r *fakeReader) CommitMessages(_ context.Context, msgs ...kafka.Message) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.committed = append(r.committed, msgs...)
	return nil
}

func (r *fakeReader) Close() error { r.closed = true; return nil }

func (r *fakeReader) commits() []kafka.Message {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]kafka.Message(nil), r.committed...)
}

type handlerFunc func(context.Context, domain.Event) error

func (f handlerFunc) Handle(ctx context.Context, ev domain.Event) error { return f(ctx, ev) }

type dlqStub struct{ n atomic.Int64 }

func (d *dlqStub) Publish(context.Context, string, []byte, map[string]string) error {
	d.n.Add(1)
	return nil
}

func event(partition int, offset int64) kafka.Message {
	value, _ := json.Marshal(domain.Event{EventID: "e", EventType: "view", VideoID: "v"})
	return kafka.Message{Partition: partition, Offset: offset, Value: value}
}

func newConsumer(r Reader, h Handler, dlq *dlqStub) *Consumer {
	return &Consumer{
		Reader: r, Handler: h, DLQ: dlq, Workers: 3, Grace: time.Second,
		Backoff: retry.Policy{MaxAttempts: 1, Base: time.Millisecond, Max: time.Millisecond},
		Log:     slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestCommitsEveryMessageInPartitionOrder(t *testing.T) {
	var msgs []kafka.Message
	for offset := range int64(20) {
		for partition := range 4 {
			msgs = append(msgs, event(partition, offset))
		}
	}
	reader := &fakeReader{messages: msgs}
	handler := handlerFunc(func(context.Context, domain.Event) error {
		time.Sleep(time.Millisecond)
		return nil
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error)
	go func() { done <- newConsumer(reader, handler, &dlqStub{}).Run(ctx) }()

	waitFor(t, func() bool { return len(reader.commits()) == len(msgs) })
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	last := map[int]int64{0: -1, 1: -1, 2: -1, 3: -1}
	for _, m := range reader.commits() {
		if m.Offset != last[m.Partition]+1 {
			t.Fatalf("partition %d: offset %d committed after %d", m.Partition, m.Offset, last[m.Partition])
		}
		last[m.Partition] = m.Offset
	}
	if !reader.closed {
		t.Fatal("reader not closed")
	}
}

func TestInvalidMessageGoesToDLQAndIsCommitted(t *testing.T) {
	reader := &fakeReader{messages: []kafka.Message{
		{Partition: 0, Offset: 0, Value: []byte("{not json")},
		{Partition: 0, Offset: 1, Value: []byte(`{"event_id":"x"}`)}, // no video_id
	}}
	dlq := &dlqStub{}
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		_ = newConsumer(reader, handlerFunc(func(context.Context, domain.Event) error { return nil }), dlq).Run(ctx)
	}()
	waitFor(t, func() bool { return len(reader.commits()) == 2 })
	cancel()
	if dlq.n.Load() != 2 {
		t.Fatalf("dlq %d", dlq.n.Load())
	}
}

func TestInfrastructureErrorsAreRetriedBeforeCommit(t *testing.T) {
	reader := &fakeReader{messages: []kafka.Message{event(0, 0)}}
	var calls atomic.Int64
	handler := handlerFunc(func(context.Context, domain.Event) error {
		if calls.Add(1) < 3 {
			return errors.New("database down")
		}
		return nil
	})
	ctx, cancel := context.WithCancel(context.Background())
	go func() { _ = newConsumer(reader, handler, &dlqStub{}).Run(ctx) }()
	waitFor(t, func() bool { return len(reader.commits()) == 1 })
	cancel()
	if calls.Load() != 3 {
		t.Fatalf("calls %d", calls.Load())
	}
}

func TestShutdownFinishesInFlightMessageAndLeavesFailingOneUncommitted(t *testing.T) {
	started := make(chan struct{})
	reader := &fakeReader{messages: []kafka.Message{event(0, 0), event(1, 0)}}
	handler := handlerFunc(func(_ context.Context, ev domain.Event) error {
		select {
		case <-started:
		default:
			close(started)
		}
		time.Sleep(50 * time.Millisecond) // a slow delivery in progress during SIGTERM
		return errors.New("still failing")
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error)
	go func() { done <- newConsumer(reader, handler, &dlqStub{}).Run(ctx) }()
	<-started
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("consumer did not stop")
	}
	if n := len(reader.commits()); n != 0 {
		t.Fatalf("%d failing messages committed; they must be redelivered", n)
	}
}
