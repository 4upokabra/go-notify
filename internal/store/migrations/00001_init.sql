-- +goose Up
CREATE TABLE subscriptions (
    id          uuid PRIMARY KEY,
    user_id     text        NOT NULL,
    video_id    text        NOT NULL,
    event_types text[]      NOT NULL DEFAULT '{}',
    channel     text        NOT NULL CHECK (channel IN ('telegram', 'webhook')),
    target      text        NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now()
);
-- the consumer looks up subscriptions by video for every event
CREATE INDEX subscriptions_video_idx ON subscriptions (video_id);
-- keyset pagination of a user's subscriptions
CREATE INDEX subscriptions_user_idx ON subscriptions (user_id, id);

CREATE TABLE notifications (
    id              uuid PRIMARY KEY,
    event_id        text        NOT NULL,
    subscription_id uuid        NOT NULL REFERENCES subscriptions (id) ON DELETE CASCADE,
    status          text        NOT NULL,
    attempts        integer     NOT NULL DEFAULT 0,
    last_error      text,
    created_at      timestamptz NOT NULL DEFAULT now(),
    sent_at         timestamptz,
    -- idempotency: one notification per (event, subscription), however many
    -- times Kafka delivers the event
    UNIQUE (event_id, subscription_id)
);

-- +goose Down
DROP TABLE notifications;
DROP TABLE subscriptions;
