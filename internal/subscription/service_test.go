package subscription

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/4upokabra/go-notify/internal/domain"
	"github.com/4upokabra/go-notify/internal/store/memstore"
)

func TestValidation(t *testing.T) {
	svc := NewService(memstore.New())
	bad := []CreateInput{
		{UserID: "", VideoID: "v", Channel: domain.ChannelTelegram, Target: "1"},
		{UserID: "u", VideoID: "v w", Channel: domain.ChannelTelegram, Target: "1"},
		{UserID: "u", VideoID: "v", Channel: "sms", Target: "1"},
		{UserID: "u", VideoID: "v", Channel: domain.ChannelTelegram, Target: "@chat"},
		{UserID: "u", VideoID: "v", Channel: domain.ChannelWebhook, Target: "ftp://x"},
		{UserID: "u", VideoID: "v", Channel: domain.ChannelWebhook, Target: "https://x", EventTypes: []string{"a b"}},
	}
	for _, in := range bad {
		if _, err := svc.Create(context.Background(), in); !errors.Is(err, domain.ErrInvalid) {
			t.Errorf("%+v: got %v, want ErrInvalid", in, err)
		}
	}
	ok := CreateInput{UserID: "u", VideoID: "v", Channel: domain.ChannelWebhook, Target: "https://example.com/hook"}
	if _, err := svc.Create(context.Background(), ok); err != nil {
		t.Fatal(err)
	}
}

func TestKeysetPagination(t *testing.T) {
	svc := NewService(memstore.New())
	ctx := context.Background()
	for i := range 5 {
		_, err := svc.Create(ctx, CreateInput{UserID: "u1", VideoID: fmt.Sprintf("v%d", i), Channel: domain.ChannelTelegram, Target: "1"})
		if err != nil {
			t.Fatal(err)
		}
	}
	_, _ = svc.Create(ctx, CreateInput{UserID: "u2", VideoID: "v", Channel: domain.ChannelTelegram, Target: "1"})

	seen := map[string]bool{}
	token := ""
	for page := 0; ; page++ {
		items, next, err := svc.List(ctx, "u1", 2, token)
		if err != nil {
			t.Fatal(err)
		}
		for _, item := range items {
			seen[item.ID] = true
		}
		if next == "" {
			break
		}
		token = next
		if page > 5 {
			t.Fatal("pagination does not end")
		}
	}
	if len(seen) != 5 {
		t.Fatalf("got %d subscriptions, want 5", len(seen))
	}
	if _, _, err := svc.List(ctx, "u1", 2, "!!"); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("bad token: %v", err)
	}
}

func TestUpdateKeepsTargetWhenEmptyAndValidates(t *testing.T) {
	svc := NewService(memstore.New())
	ctx := context.Background()
	sub, _ := svc.Create(ctx, CreateInput{UserID: "u", VideoID: "v", Channel: domain.ChannelTelegram, Target: "42"})

	updated, err := svc.Update(ctx, sub.ID, []string{"click"}, "")
	if err != nil || updated.Target != "42" || updated.EventTypes[0] != "click" {
		t.Fatalf("%+v %v", updated, err)
	}
	if _, err := svc.Update(ctx, sub.ID, nil, "not-a-chat"); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("got %v", err)
	}
	if _, err := svc.Update(ctx, "missing", nil, ""); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("got %v", err)
	}
	if err := svc.Delete(ctx, sub.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Get(ctx, sub.ID); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("got %v", err)
	}
}
