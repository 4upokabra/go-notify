// Package consumer reads events from Kafka with a bounded pool of workers.
package consumer

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"

	"github.com/4upokabra/go-notify/internal/domain"
	"github.com/4upokabra/go-notify/internal/notify"
	"github.com/4upokabra/go-notify/internal/retry"
	"github.com/4upokabra/go-notify/internal/telemetry"
)

type Reader interface {
	FetchMessage(ctx context.Context) (kafka.Message, error)
	CommitMessages(ctx context.Context, msgs ...kafka.Message) error
	Close() error
}

type Handler interface {
	Handle(ctx context.Context, ev domain.Event) error
}

// Consumer fetches messages and hands them to Workers goroutines.
//
// Every partition is always processed by the same worker (partition % Workers),
// one message at a time. So messages of a partition finish in order and the
// committed offset never jumps over a message that is still being processed.
// Parallelism is therefore min(Workers, partitions).
type Consumer struct {
	Reader  Reader
	Handler Handler
	DLQ     notify.DLQ
	Workers int
	// Pause between attempts when the handler hits an infrastructure error.
	Backoff retry.Policy
	// How long in-flight messages may run after shutdown starts.
	Grace time.Duration
	Log   *slog.Logger
}

func (c *Consumer) Run(ctx context.Context) error {
	// In-flight work outlives ctx by Grace, so a SIGTERM does not cut a delivery in half.
	work, cancelWork := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelWork()
	stopGrace := context.AfterFunc(ctx, func() { time.AfterFunc(c.Grace, cancelWork) })
	defer stopGrace()

	queues := make([]chan kafka.Message, c.Workers)
	var wg sync.WaitGroup
	for i := range queues {
		queues[i] = make(chan kafka.Message)
		wg.Add(1)
		go func(queue <-chan kafka.Message) {
			defer wg.Done()
			for msg := range queue {
				c.process(ctx, work, msg)
			}
		}(queues[i])
	}

	var fetchErr error
	for {
		msg, err := c.Reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() == nil {
				fetchErr = err
			}
			break
		}
		queues[msg.Partition%c.Workers] <- msg
	}
	for _, queue := range queues {
		close(queue)
	}
	wg.Wait()
	c.Log.Info("consumer stopped")
	return errors.Join(fetchErr, c.Reader.Close())
}

type headerCarrier []kafka.Header

func (h headerCarrier) Get(key string) string {
	for _, header := range h {
		if header.Key == key {
			return string(header.Value)
		}
	}
	return ""
}
func (h headerCarrier) Set(string, string) {}
func (h headerCarrier) Keys() []string {
	keys := make([]string, len(h))
	for i, header := range h {
		keys[i] = header.Key
	}
	return keys
}

// process handles one message and commits it. Infrastructure errors are retried
// until they pass; during shutdown the message is left uncommitted instead.
func (c *Consumer) process(shutdown, work context.Context, msg kafka.Message) {
	// Continue the producer's trace: its context came in the Kafka headers.
	work = otel.GetTextMapPropagator().Extract(work, headerCarrier(msg.Headers))

	var ev domain.Event
	if err := json.Unmarshal(msg.Value, &ev); err != nil || ev.Validate() != nil {
		reason := "invalid event"
		if err != nil {
			reason = err.Error()
		}
		telemetry.EventsProcessed.WithLabelValues("invalid").Inc()
		if err := c.DLQ.Publish(work, string(msg.Key), msg.Value, map[string]string{"reason": reason}); err != nil {
			c.Log.Error("DLQ publish failed, message stays uncommitted", "offset", msg.Offset, "error", err)
			return
		}
		telemetry.DeadLetters.Inc()
		c.commit(work, msg)
		return
	}

	for failed := 1; ; failed++ {
		err := c.Handler.Handle(work, ev)
		if err == nil {
			break
		}
		telemetry.EventsProcessed.WithLabelValues("retry").Inc()
		c.Log.Warn("handling failed, will retry", "event_id", ev.EventID, "attempt", failed, "error", err)
		if shutdown.Err() != nil || work.Err() != nil {
			return // not committed: redelivered after the restart
		}
		select {
		case <-shutdown.Done():
			return
		case <-time.After(c.Backoff.Delay(failed)):
		}
	}
	telemetry.EventsProcessed.WithLabelValues("ok").Inc()
	c.commit(work, msg)
}

func (c *Consumer) commit(ctx context.Context, msg kafka.Message) {
	if err := c.Reader.CommitMessages(ctx, msg); err != nil {
		// Not fatal: the message is redelivered and the idempotent handler skips it.
		c.Log.Warn("commit failed", "partition", msg.Partition, "offset", msg.Offset, "error", err)
	}
}

// ReportLag publishes the reader's lag as a metric until ctx is done.
func ReportLag(ctx context.Context, reader *kafka.Reader, every time.Duration) {
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			telemetry.ConsumerLag.Set(float64(reader.Stats().Lag))
		}
	}
}

// Ensure the propagation types line up at compile time.
var _ propagation.TextMapCarrier = headerCarrier(nil)
