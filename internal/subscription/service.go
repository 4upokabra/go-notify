// Package subscription validates and manages subscriptions; both the REST and
// the gRPC API call it, so the rules live in one place.
package subscription

import (
	"context"
	"encoding/base64"
	"fmt"
	"net/url"
	"regexp"
	"strconv"

	"github.com/4upokabra/go-notify/internal/domain"
	"github.com/4upokabra/go-notify/internal/store"
)

const (
	defaultPageSize = 50
	maxPageSize     = 200
)

var idPattern = regexp.MustCompile(`^[A-Za-z0-9_\-]{1,64}$`)

type Service struct {
	store store.Store
}

func NewService(s store.Store) *Service { return &Service{store: s} }

type CreateInput struct {
	UserID     string         `json:"user_id"`
	VideoID    string         `json:"video_id"`
	EventTypes []string       `json:"event_types"`
	Channel    domain.Channel `json:"channel"`
	Target     string         `json:"target"`
}

func invalid(format string, args ...any) error {
	return fmt.Errorf("%w: %s", domain.ErrInvalid, fmt.Sprintf(format, args...))
}

func validateTarget(channel domain.Channel, target string) error {
	switch channel {
	case domain.ChannelTelegram:
		if _, err := strconv.ParseInt(target, 10, 64); err != nil {
			return invalid("telegram target must be a numeric chat id")
		}
	case domain.ChannelWebhook:
		u, err := url.Parse(target)
		if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" {
			return invalid("webhook target must be an http(s) URL")
		}
	default:
		return invalid("channel must be telegram or webhook")
	}
	return nil
}

func validateEventTypes(types []string) error {
	if len(types) > 10 {
		return invalid("at most 10 event types")
	}
	for _, t := range types {
		if !idPattern.MatchString(t) {
			return invalid("bad event type %q", t)
		}
	}
	return nil
}

func (s *Service) Create(ctx context.Context, in CreateInput) (domain.Subscription, error) {
	if !idPattern.MatchString(in.UserID) || !idPattern.MatchString(in.VideoID) {
		return domain.Subscription{}, invalid("user_id and video_id: 1-64 letters, digits, _ or -")
	}
	if err := validateEventTypes(in.EventTypes); err != nil {
		return domain.Subscription{}, err
	}
	if err := validateTarget(in.Channel, in.Target); err != nil {
		return domain.Subscription{}, err
	}
	return s.store.CreateSubscription(ctx, domain.Subscription{
		UserID: in.UserID, VideoID: in.VideoID, EventTypes: in.EventTypes,
		Channel: in.Channel, Target: in.Target,
	})
}

func (s *Service) Get(ctx context.Context, id string) (domain.Subscription, error) {
	return s.store.GetSubscription(ctx, id)
}

// List returns one page and an opaque token for the next one ("" at the end).
func (s *Service) List(ctx context.Context, userID string, pageSize int, pageToken string) ([]domain.Subscription, string, error) {
	if !idPattern.MatchString(userID) {
		return nil, "", invalid("user_id is required")
	}
	if pageSize <= 0 {
		pageSize = defaultPageSize
	}
	pageSize = min(pageSize, maxPageSize)
	after := ""
	if pageToken != "" {
		raw, err := base64.RawURLEncoding.DecodeString(pageToken)
		if err != nil {
			return nil, "", invalid("bad page_token")
		}
		after = string(raw)
	}
	// One extra row tells whether there is a next page without a COUNT(*).
	items, err := s.store.ListSubscriptions(ctx, userID, pageSize+1, after)
	if err != nil {
		return nil, "", err
	}
	next := ""
	if len(items) > pageSize {
		items = items[:pageSize]
		next = base64.RawURLEncoding.EncodeToString([]byte(items[len(items)-1].ID))
	}
	return items, next, nil
}

func (s *Service) Update(ctx context.Context, id string, eventTypes []string, target string) (domain.Subscription, error) {
	current, err := s.store.GetSubscription(ctx, id)
	if err != nil {
		return domain.Subscription{}, err
	}
	if err := validateEventTypes(eventTypes); err != nil {
		return domain.Subscription{}, err
	}
	if target == "" {
		target = current.Target
	}
	if err := validateTarget(current.Channel, target); err != nil {
		return domain.Subscription{}, err
	}
	return s.store.UpdateSubscription(ctx, id, eventTypes, target)
}

func (s *Service) Delete(ctx context.Context, id string) error {
	return s.store.DeleteSubscription(ctx, id)
}
