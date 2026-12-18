//go:build integration

package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/4upokabra/go-notify/internal/domain"
)

func startPostgres(t *testing.T) *Postgres {
	t.Helper()
	ctx := context.Background()
	container, err := postgres.Run(ctx, "postgres:16-alpine",
		postgres.WithDatabase("notify"), postgres.WithUsername("notify"), postgres.WithPassword("notify"),
		testcontainers.WithWaitStrategy(wait.ForLog("database system is ready to accept connections").
			WithOccurrence(2).WithStartupTimeout(60*time.Second)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = container.Terminate(context.Background()) })
	dsn, err := container.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	if err := Migrate(ctx, dsn); err != nil {
		t.Fatal(err)
	}
	pg, err := NewPostgres(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pg.Close)
	return pg
}

func TestPostgresStore(t *testing.T) {
	pg := startPostgres(t)
	ctx := context.Background()

	all, err := pg.CreateSubscription(ctx, domain.Subscription{UserID: "u1", VideoID: "v1", Channel: domain.ChannelTelegram, Target: "1"})
	if err != nil {
		t.Fatal(err)
	}
	clicks, _ := pg.CreateSubscription(ctx, domain.Subscription{UserID: "u1", VideoID: "v1", Channel: domain.ChannelWebhook, Target: "https://x", EventTypes: []string{"click"}})
	_, _ = pg.CreateSubscription(ctx, domain.Subscription{UserID: "u2", VideoID: "v2", Channel: domain.ChannelTelegram, Target: "2"})

	t.Run("match by video and event type", func(t *testing.T) {
		views, err := pg.MatchSubscriptions(ctx, "v1", "view")
		if err != nil || len(views) != 1 || views[0].ID != all.ID {
			t.Fatalf("%v %v", views, err)
		}
		both, _ := pg.MatchSubscriptions(ctx, "v1", "click")
		if len(both) != 2 {
			t.Fatalf("got %d", len(both))
		}
	})

	t.Run("keyset pagination", func(t *testing.T) {
		first, _ := pg.ListSubscriptions(ctx, "u1", 1, "")
		second, _ := pg.ListSubscriptions(ctx, "u1", 1, first[0].ID)
		rest, _ := pg.ListSubscriptions(ctx, "u1", 1, second[0].ID)
		if len(first) != 1 || len(second) != 1 || len(rest) != 0 || first[0].ID == second[0].ID {
			t.Fatalf("%v %v %v", first, second, rest)
		}
	})

	t.Run("claim is idempotent", func(t *testing.T) {
		id1, status1, err := pg.ClaimNotification(ctx, "e1", all.ID)
		if err != nil || status1 != domain.StatusPending {
			t.Fatalf("%s %v", status1, err)
		}
		if err := pg.MarkSent(ctx, id1, 2); err != nil {
			t.Fatal(err)
		}
		id2, status2, err := pg.ClaimNotification(ctx, "e1", all.ID)
		if err != nil || id2 != id1 || status2 != domain.StatusSent {
			t.Fatalf("second claim: %s %s %v", id2, status2, err)
		}
		failedID, _, _ := pg.ClaimNotification(ctx, "e2", all.ID)
		if err := pg.MarkFailed(ctx, failedID, 5, "HTTP 403"); err != nil {
			t.Fatal(err)
		}
		if _, status, _ := pg.ClaimNotification(ctx, "e2", all.ID); status != domain.StatusFailed {
			t.Fatalf("status %s", status)
		}
	})

	t.Run("update and delete", func(t *testing.T) {
		updated, err := pg.UpdateSubscription(ctx, clicks.ID, nil, "https://y")
		if err != nil || updated.Target != "https://y" || len(updated.EventTypes) != 0 {
			t.Fatalf("%+v %v", updated, err)
		}
		if err := pg.DeleteSubscription(ctx, clicks.ID); err != nil {
			t.Fatal(err)
		}
		if _, err := pg.GetSubscription(ctx, clicks.ID); !errors.Is(err, domain.ErrNotFound) {
			t.Fatalf("got %v", err)
		}
		if err := pg.DeleteSubscription(ctx, clicks.ID); !errors.Is(err, domain.ErrNotFound) {
			t.Fatalf("got %v", err)
		}
		if _, _, err := pg.ClaimNotification(ctx, "e3", clicks.ID); !errors.Is(err, domain.ErrNotFound) {
			t.Fatalf("claim for a deleted subscription: %v", err)
		}
		if _, err := pg.GetSubscription(ctx, "not-a-uuid"); !errors.Is(err, domain.ErrNotFound) {
			t.Fatalf("got %v", err)
		}
	})
}
