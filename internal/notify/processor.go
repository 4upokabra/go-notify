// Package notify turns one event into notifications for every matching subscription.
package notify

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"golang.org/x/sync/errgroup"

	"github.com/4upokabra/go-notify/internal/domain"
	"github.com/4upokabra/go-notify/internal/retry"
	"github.com/4upokabra/go-notify/internal/sender"
	"github.com/4upokabra/go-notify/internal/store"
	"github.com/4upokabra/go-notify/internal/telemetry"
)

// DLQ receives what could not be delivered, for a human or a replay job.
type DLQ interface {
	Publish(ctx context.Context, key string, value []byte, headers map[string]string) error
}

type Processor struct {
	Store       store.Store
	Sender      sender.Sender
	DLQ         DLQ
	Policy      retry.Policy
	SendTimeout time.Duration
	// Parallel deliveries for one event (one video can have many subscribers).
	Parallel int
	Log      *slog.Logger
}

var tracer = otel.Tracer("github.com/4upokabra/go-notify/internal/notify")

// Handle processes one event. A non-nil error means an infrastructure problem
// (database down): the caller must not commit the message, so it comes again.
// Delivery failures are not errors here: they end in the DLQ.
func (p *Processor) Handle(ctx context.Context, ev domain.Event) error {
	ctx, span := tracer.Start(ctx, "notify.handle_event")
	defer span.End()
	span.SetAttributes(attribute.String("event.id", ev.EventID), attribute.String("video.id", ev.VideoID))

	subs, err := p.Store.MatchSubscriptions(ctx, ev.VideoID, ev.EventType)
	if err != nil {
		span.SetStatus(codes.Error, err.Error())
		return fmt.Errorf("match subscriptions: %w", err)
	}
	span.SetAttributes(attribute.Int("subscriptions", len(subs)))

	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(max(1, p.Parallel))
	for _, sub := range subs {
		g.Go(func() error { return p.deliver(gctx, ev, sub) })
	}
	return g.Wait()
}

func (p *Processor) deliver(ctx context.Context, ev domain.Event, sub domain.Subscription) error {
	channel := string(sub.Channel)
	id, status, err := p.Store.ClaimNotification(ctx, ev.EventID, sub.ID)
	switch {
	case errors.Is(err, domain.ErrNotFound):
		return nil // unsubscribed while the event was in flight
	case err != nil:
		return fmt.Errorf("claim notification: %w", err)
	case status == domain.StatusSent, status == domain.StatusFailed:
		// Already handled by an earlier delivery of this message (Kafka is at-least-once).
		telemetry.Notifications.WithLabelValues(channel, "duplicate").Inc()
		return nil
	}

	ctx, span := tracer.Start(ctx, "notify.send")
	defer span.End()
	span.SetAttributes(attribute.String("channel", channel), attribute.String("subscription.id", sub.ID))

	started := time.Now()
	attempts, sendErr := retry.Do(ctx, p.Policy, func(ctx context.Context) error {
		ctx, cancel := context.WithTimeout(ctx, p.SendTimeout)
		defer cancel()
		return p.Sender.Send(ctx, sender.Message{Subscription: sub, Event: ev})
	})
	telemetry.SendDuration.WithLabelValues(channel).Observe(time.Since(started).Seconds())
	telemetry.SendAttempts.Observe(float64(attempts))
	span.SetAttributes(attribute.Int("attempts", attempts))

	if sendErr == nil {
		telemetry.Notifications.WithLabelValues(channel, "sent").Inc()
		return p.Store.MarkSent(ctx, id, attempts)
	}
	if ctx.Err() != nil {
		// Shutting down: leave it pending, the message is redelivered after restart.
		return ctx.Err()
	}
	span.SetStatus(codes.Error, sendErr.Error())
	telemetry.Notifications.WithLabelValues(channel, "failed").Inc()
	p.Log.Warn("delivery failed", "event_id", ev.EventID, "subscription_id", sub.ID,
		"attempts", attempts, "permanent", retry.IsPermanent(sendErr), "error", sendErr)

	// DLQ first, then the status: if marking fails, the redelivered message
	// tries again instead of skipping a notification that never reached the DLQ.
	payload, _ := json.Marshal(map[string]any{
		"event": ev, "subscription_id": sub.ID, "attempts": attempts, "error": sendErr.Error(),
	})
	if err := p.DLQ.Publish(ctx, ev.EventID, payload, map[string]string{"reason": "delivery_failed"}); err != nil {
		return fmt.Errorf("publish to DLQ: %w", err)
	}
	telemetry.DeadLetters.Inc()
	return p.Store.MarkFailed(ctx, id, attempts, sendErr.Error())
}
