// Package memstore is an in-memory store.Store for unit tests.
package memstore

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/4upokabra/go-notify/internal/domain"
)

type notification struct {
	id       string
	status   domain.NotificationStatus
	attempts int
	reason   string
}

type Store struct {
	mu            sync.Mutex
	subscriptions map[string]domain.Subscription
	notifications map[[2]string]*notification // (event, subscription)
	byID          map[string]*notification
	// FailWith makes every call return this error (simulates the database being down).
	FailWith error
}

func New() *Store {
	return &Store{
		subscriptions: map[string]domain.Subscription{},
		notifications: map[[2]string]*notification{},
		byID:          map[string]*notification{},
	}
}

func (s *Store) CreateSubscription(_ context.Context, sub domain.Subscription) (domain.Subscription, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.FailWith != nil {
		return domain.Subscription{}, s.FailWith
	}
	sub.ID = uuid.NewString()
	sub.CreatedAt = time.Now().UTC()
	if sub.EventTypes == nil {
		sub.EventTypes = []string{}
	}
	s.subscriptions[sub.ID] = sub
	return sub, nil
}

func (s *Store) GetSubscription(_ context.Context, id string) (domain.Subscription, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sub, ok := s.subscriptions[id]
	if !ok {
		return sub, domain.ErrNotFound
	}
	return sub, nil
}

func (s *Store) ListSubscriptions(_ context.Context, userID string, limit int, after string) ([]domain.Subscription, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []domain.Subscription
	for _, sub := range s.subscriptions {
		if sub.UserID == userID && sub.ID > after {
			out = append(out, sub)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (s *Store) UpdateSubscription(_ context.Context, id string, eventTypes []string, target string) (domain.Subscription, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sub, ok := s.subscriptions[id]
	if !ok {
		return sub, domain.ErrNotFound
	}
	if eventTypes == nil {
		eventTypes = []string{}
	}
	sub.EventTypes, sub.Target = eventTypes, target
	s.subscriptions[id] = sub
	return sub, nil
}

func (s *Store) DeleteSubscription(_ context.Context, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.subscriptions[id]; !ok {
		return domain.ErrNotFound
	}
	delete(s.subscriptions, id)
	return nil
}

func (s *Store) MatchSubscriptions(_ context.Context, videoID, eventType string) ([]domain.Subscription, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.FailWith != nil {
		return nil, s.FailWith
	}
	var out []domain.Subscription
	for _, sub := range s.subscriptions {
		if sub.VideoID == videoID && sub.Wants(eventType) {
			out = append(out, sub)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

func (s *Store) ClaimNotification(_ context.Context, eventID, subscriptionID string) (string, domain.NotificationStatus, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.FailWith != nil {
		return "", "", s.FailWith
	}
	key := [2]string{eventID, subscriptionID}
	if n, ok := s.notifications[key]; ok {
		return n.id, n.status, nil
	}
	n := &notification{id: uuid.NewString(), status: domain.StatusPending}
	s.notifications[key] = n
	s.byID[n.id] = n
	return n.id, n.status, nil
}

func (s *Store) MarkSent(_ context.Context, id string, attempts int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if n, ok := s.byID[id]; ok {
		n.status, n.attempts = domain.StatusSent, attempts
	}
	return nil
}

func (s *Store) MarkFailed(_ context.Context, id string, attempts int, reason string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if n, ok := s.byID[id]; ok {
		n.status, n.attempts, n.reason = domain.StatusFailed, attempts, reason
	}
	return nil
}

func (s *Store) Ping(context.Context) error { return s.FailWith }

// Status returns the notification status for (event, subscription), for assertions.
func (s *Store) Status(eventID, subscriptionID string) (domain.NotificationStatus, int, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	n, ok := s.notifications[[2]string{eventID, subscriptionID}]
	if !ok {
		return "", 0, false
	}
	return n.status, n.attempts, true
}
