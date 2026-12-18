// Package domain holds the types shared by the API, the store and the consumer.
package domain

import (
	"errors"
	"time"
)

var (
	ErrNotFound = errors.New("not found")
	ErrInvalid  = errors.New("invalid argument")
)

type Channel string

const (
	ChannelTelegram Channel = "telegram"
	ChannelWebhook  Channel = "webhook"
)

func (c Channel) Valid() bool { return c == ChannelTelegram || c == ChannelWebhook }

type Subscription struct {
	ID         string    `json:"id"`
	UserID     string    `json:"user_id"`
	VideoID    string    `json:"video_id"`
	EventTypes []string  `json:"event_types"` // empty: every event type
	Channel    Channel   `json:"channel"`
	Target     string    `json:"target"` // chat id or URL
	CreatedAt  time.Time `json:"created_at"`
}

// Wants reports whether the subscription asked for this event type.
func (s Subscription) Wants(eventType string) bool {
	if len(s.EventTypes) == 0 {
		return true
	}
	for _, t := range s.EventTypes {
		if t == eventType {
			return true
		}
	}
	return false
}

// Event is what event-ingest publishes: a view postback or a tracking click.
type Event struct {
	EventID   string    `json:"event_id"`
	EventType string    `json:"event_type"`
	Source    string    `json:"source"`
	VideoID   string    `json:"video_id"`
	TS        time.Time `json:"ts"`
}

func (e Event) Validate() error {
	if e.EventID == "" || e.EventType == "" || e.VideoID == "" {
		return errors.New("event_id, event_type and video_id are required")
	}
	return nil
}

type NotificationStatus string

const (
	StatusPending NotificationStatus = "pending"
	StatusSent    NotificationStatus = "sent"
	StatusFailed  NotificationStatus = "failed"
)
