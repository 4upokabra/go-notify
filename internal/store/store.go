// Package store keeps subscriptions and notifications.
package store

import (
	"context"

	"github.com/4upokabra/go-notify/internal/domain"
)

// Store is what the rest of the service needs from persistence. Postgres in
// production, memstore in unit tests.
type Store interface {
	CreateSubscription(ctx context.Context, s domain.Subscription) (domain.Subscription, error)
	GetSubscription(ctx context.Context, id string) (domain.Subscription, error)
	// ListSubscriptions returns up to limit subscriptions of a user with id > after (keyset pagination).
	ListSubscriptions(ctx context.Context, userID string, limit int, after string) ([]domain.Subscription, error)
	UpdateSubscription(ctx context.Context, id string, eventTypes []string, target string) (domain.Subscription, error)
	DeleteSubscription(ctx context.Context, id string) error

	// MatchSubscriptions returns the subscriptions of a video that want this event type.
	MatchSubscriptions(ctx context.Context, videoID, eventType string) ([]domain.Subscription, error)
	// ClaimNotification creates the notification for (event, subscription) or
	// returns the existing one, so a redelivered event is not sent twice.
	ClaimNotification(ctx context.Context, eventID, subscriptionID string) (id string, status domain.NotificationStatus, err error)
	MarkSent(ctx context.Context, id string, attempts int) error
	MarkFailed(ctx context.Context, id string, attempts int, reason string) error

	Ping(ctx context.Context) error
}
