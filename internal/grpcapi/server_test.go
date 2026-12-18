package grpcapi

import (
	"context"
	"net"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	notifyv1 "github.com/4upokabra/go-notify/gen/notify/v1"
	"github.com/4upokabra/go-notify/internal/store/memstore"
	"github.com/4upokabra/go-notify/internal/subscription"
)

// A real gRPC server and client over an in-memory listener: the same code
// path as over the network (encoding, status codes), without ports.
func client(t *testing.T) notifyv1.SubscriptionServiceClient {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	notifyv1.RegisterSubscriptionServiceServer(srv, NewServer(subscription.NewService(memstore.New())))
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return notifyv1.NewSubscriptionServiceClient(conn)
}

func TestCRUDOverGRPC(t *testing.T) {
	c := client(t)
	ctx := context.Background()

	created, err := c.CreateSubscription(ctx, &notifyv1.CreateSubscriptionRequest{
		UserId: "u1", VideoId: "v1", Channel: notifyv1.Channel_CHANNEL_WEBHOOK, Target: "https://example.com/h",
	})
	if err != nil {
		t.Fatal(err)
	}
	id := created.GetSubscription().GetId()
	if created.GetSubscription().GetChannel() != notifyv1.Channel_CHANNEL_WEBHOOK {
		t.Fatal("channel lost")
	}
	got, err := c.GetSubscription(ctx, &notifyv1.GetSubscriptionRequest{Id: id})
	if err != nil || got.GetSubscription().GetVideoId() != "v1" {
		t.Fatalf("%v %v", got, err)
	}
	updated, err := c.UpdateSubscription(ctx, &notifyv1.UpdateSubscriptionRequest{Id: id, EventTypes: []string{"click"}})
	if err != nil || updated.GetSubscription().GetEventTypes()[0] != "click" {
		t.Fatalf("%v %v", updated, err)
	}
	list, err := c.ListSubscriptions(ctx, &notifyv1.ListSubscriptionsRequest{UserId: "u1"})
	if err != nil || len(list.GetSubscriptions()) != 1 {
		t.Fatalf("%v %v", list, err)
	}
	if _, err := c.DeleteSubscription(ctx, &notifyv1.DeleteSubscriptionRequest{Id: id}); err != nil {
		t.Fatal(err)
	}
}

func TestErrorCodes(t *testing.T) {
	c := client(t)
	ctx := context.Background()
	_, err := c.GetSubscription(ctx, &notifyv1.GetSubscriptionRequest{Id: "missing"})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("got %v", err)
	}
	_, err = c.CreateSubscription(ctx, &notifyv1.CreateSubscriptionRequest{UserId: "u", VideoId: "v"})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("got %v", err)
	}
}
