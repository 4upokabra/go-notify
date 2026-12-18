package store

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	_ "github.com/jackc/pgx/v5/stdlib" // database/sql driver for goose
	"github.com/pressly/goose/v3"

	"github.com/4upokabra/go-notify/internal/domain"
)

//go:embed migrations/*.sql
var migrations embed.FS

// Migrate applies the embedded goose migrations.
func Migrate(ctx context.Context, dsn string) error {
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return err
	}
	defer db.Close()
	goose.SetBaseFS(migrations)
	if err := goose.SetDialect("postgres"); err != nil {
		return err
	}
	return goose.UpContext(ctx, db, "migrations")
}

type Postgres struct {
	pool *pgxpool.Pool
}

func NewPostgres(ctx context.Context, dsn string) (*Postgres, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, err
	}
	return &Postgres{pool: pool}, nil
}

func (p *Postgres) Close() { p.pool.Close() }

func (p *Postgres) Ping(ctx context.Context) error { return p.pool.Ping(ctx) }

const subscriptionColumns = "id, user_id, video_id, event_types, channel, target, created_at"

func scanSubscription(row pgx.Row) (domain.Subscription, error) {
	var s domain.Subscription
	var channel string
	err := row.Scan(&s.ID, &s.UserID, &s.VideoID, &s.EventTypes, &channel, &s.Target, &s.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return s, domain.ErrNotFound
	}
	s.Channel = domain.Channel(channel)
	return s, err
}

func (p *Postgres) CreateSubscription(ctx context.Context, s domain.Subscription) (domain.Subscription, error) {
	if s.EventTypes == nil {
		s.EventTypes = []string{}
	}
	row := p.pool.QueryRow(ctx,
		`INSERT INTO subscriptions (id, user_id, video_id, event_types, channel, target)
		 VALUES ($1, $2, $3, $4, $5, $6) RETURNING `+subscriptionColumns,
		uuid.NewString(), s.UserID, s.VideoID, s.EventTypes, string(s.Channel), s.Target)
	return scanSubscription(row)
}

func (p *Postgres) GetSubscription(ctx context.Context, id string) (domain.Subscription, error) {
	if _, err := uuid.Parse(id); err != nil {
		return domain.Subscription{}, domain.ErrNotFound
	}
	return scanSubscription(p.pool.QueryRow(ctx,
		`SELECT `+subscriptionColumns+` FROM subscriptions WHERE id = $1`, id))
}

func (p *Postgres) ListSubscriptions(ctx context.Context, userID string, limit int, after string) ([]domain.Subscription, error) {
	if after == "" {
		after = uuid.Nil.String()
	}
	rows, err := p.pool.Query(ctx,
		`SELECT `+subscriptionColumns+` FROM subscriptions
		 WHERE user_id = $1 AND id > $2 ORDER BY id LIMIT $3`, userID, after, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []domain.Subscription
	for rows.Next() {
		s, err := scanSubscription(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

func (p *Postgres) UpdateSubscription(ctx context.Context, id string, eventTypes []string, target string) (domain.Subscription, error) {
	if _, err := uuid.Parse(id); err != nil {
		return domain.Subscription{}, domain.ErrNotFound
	}
	if eventTypes == nil {
		eventTypes = []string{}
	}
	return scanSubscription(p.pool.QueryRow(ctx,
		`UPDATE subscriptions SET event_types = $2, target = $3 WHERE id = $1 RETURNING `+subscriptionColumns,
		id, eventTypes, target))
}

func (p *Postgres) DeleteSubscription(ctx context.Context, id string) error {
	if _, err := uuid.Parse(id); err != nil {
		return domain.ErrNotFound
	}
	tag, err := p.pool.Exec(ctx, `DELETE FROM subscriptions WHERE id = $1`, id)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return domain.ErrNotFound
	}
	return nil
}

func (p *Postgres) MatchSubscriptions(ctx context.Context, videoID, eventType string) ([]domain.Subscription, error) {
	rows, err := p.pool.Query(ctx,
		`SELECT `+subscriptionColumns+` FROM subscriptions
		 WHERE video_id = $1 AND (cardinality(event_types) = 0 OR $2 = ANY(event_types))`,
		videoID, eventType)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []domain.Subscription
	for rows.Next() {
		s, err := scanSubscription(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

func (p *Postgres) ClaimNotification(ctx context.Context, eventID, subscriptionID string) (string, domain.NotificationStatus, error) {
	// The no-op DO UPDATE makes RETURNING give back the existing row on conflict.
	var id, status string
	err := p.pool.QueryRow(ctx,
		`INSERT INTO notifications (id, event_id, subscription_id, status)
		 VALUES ($1, $2, $3, 'pending')
		 ON CONFLICT (event_id, subscription_id) DO UPDATE SET status = notifications.status
		 RETURNING id, status`,
		uuid.NewString(), eventID, subscriptionID).Scan(&id, &status)
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23503" { // subscription deleted meanwhile
		return "", "", fmt.Errorf("subscription %s: %w", subscriptionID, domain.ErrNotFound)
	}
	return id, domain.NotificationStatus(status), err
}

func (p *Postgres) MarkSent(ctx context.Context, id string, attempts int) error {
	_, err := p.pool.Exec(ctx,
		`UPDATE notifications SET status = 'sent', attempts = $2, sent_at = now(), last_error = NULL WHERE id = $1`,
		id, attempts)
	return err
}

func (p *Postgres) MarkFailed(ctx context.Context, id string, attempts int, reason string) error {
	_, err := p.pool.Exec(ctx,
		`UPDATE notifications SET status = 'failed', attempts = $2, last_error = $3 WHERE id = $1`,
		id, attempts, reason)
	return err
}
