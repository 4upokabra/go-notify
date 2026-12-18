// Package sender delivers a notification to Telegram or a webhook.
package sender

import (
	"context"
	"fmt"
	"net/http"

	"github.com/4upokabra/go-notify/internal/domain"
	"github.com/4upokabra/go-notify/internal/retry"
)

type Message struct {
	Subscription domain.Subscription
	Event        domain.Event
}

func (m Message) Text() string {
	return fmt.Sprintf("Видео %s: новое событие «%s» (источник %s)", m.Event.VideoID, m.Event.EventType, m.Event.Source)
}

type Sender interface {
	Send(ctx context.Context, msg Message) error
}

// Router picks the sender by the subscription's channel.
type Router struct {
	Telegram Sender
	Webhook  Sender
}

func (r Router) Send(ctx context.Context, msg Message) error {
	switch msg.Subscription.Channel {
	case domain.ChannelTelegram:
		return r.Telegram.Send(ctx, msg)
	case domain.ChannelWebhook:
		return r.Webhook.Send(ctx, msg)
	default:
		return retry.Permanent{Err: fmt.Errorf("unknown channel %q", msg.Subscription.Channel)}
	}
}

// classify turns an HTTP status into "retry" (nil error is not returned here),
// or a permanent error. 408 and 429 are worth retrying, other 4xx are not.
func classify(status int, body string) error {
	switch {
	case status >= 200 && status < 300:
		return nil
	case status == http.StatusTooManyRequests, status == http.StatusRequestTimeout, status >= 500:
		return fmt.Errorf("HTTP %d: %s", status, body)
	default:
		return retry.Permanent{Err: fmt.Errorf("HTTP %d: %s", status, body)}
	}
}
