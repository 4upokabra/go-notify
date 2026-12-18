// Package grpcapi exposes the same subscription operations over gRPC.
package grpcapi

import (
	"context"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	notifyv1 "github.com/4upokabra/go-notify/gen/notify/v1"
	"github.com/4upokabra/go-notify/internal/domain"
	"github.com/4upokabra/go-notify/internal/subscription"
)

type Server struct {
	notifyv1.UnimplementedSubscriptionServiceServer
	svc *subscription.Service
}

func NewServer(svc *subscription.Service) *Server { return &Server{svc: svc} }

var channels = map[notifyv1.Channel]domain.Channel{
	notifyv1.Channel_CHANNEL_TELEGRAM: domain.ChannelTelegram,
	notifyv1.Channel_CHANNEL_WEBHOOK:  domain.ChannelWebhook,
}

func toProto(s domain.Subscription) *notifyv1.Subscription {
	channel := notifyv1.Channel_CHANNEL_UNSPECIFIED
	for p, d := range channels {
		if d == s.Channel {
			channel = p
		}
	}
	return &notifyv1.Subscription{
		Id: s.ID, UserId: s.UserID, VideoId: s.VideoID, EventTypes: s.EventTypes,
		Channel: channel, Target: s.Target, CreatedAt: timestamppb.New(s.CreatedAt),
	}
}

// toStatus maps domain errors to gRPC codes; internal details are not leaked.
func toStatus(err error) error {
	switch {
	case errors.Is(err, domain.ErrInvalid):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, domain.ErrNotFound):
		return status.Error(codes.NotFound, "subscription not found")
	default:
		return status.Error(codes.Internal, "internal error")
	}
}

func (s *Server) CreateSubscription(ctx context.Context, req *notifyv1.CreateSubscriptionRequest) (*notifyv1.CreateSubscriptionResponse, error) {
	sub, err := s.svc.Create(ctx, subscription.CreateInput{
		UserID: req.GetUserId(), VideoID: req.GetVideoId(), EventTypes: req.GetEventTypes(),
		Channel: channels[req.GetChannel()], Target: req.GetTarget(),
	})
	if err != nil {
		return nil, toStatus(err)
	}
	return &notifyv1.CreateSubscriptionResponse{Subscription: toProto(sub)}, nil
}

func (s *Server) GetSubscription(ctx context.Context, req *notifyv1.GetSubscriptionRequest) (*notifyv1.GetSubscriptionResponse, error) {
	sub, err := s.svc.Get(ctx, req.GetId())
	if err != nil {
		return nil, toStatus(err)
	}
	return &notifyv1.GetSubscriptionResponse{Subscription: toProto(sub)}, nil
}

func (s *Server) ListSubscriptions(ctx context.Context, req *notifyv1.ListSubscriptionsRequest) (*notifyv1.ListSubscriptionsResponse, error) {
	items, next, err := s.svc.List(ctx, req.GetUserId(), int(req.GetPageSize()), req.GetPageToken())
	if err != nil {
		return nil, toStatus(err)
	}
	out := &notifyv1.ListSubscriptionsResponse{NextPageToken: next}
	for _, item := range items {
		out.Subscriptions = append(out.Subscriptions, toProto(item))
	}
	return out, nil
}

func (s *Server) UpdateSubscription(ctx context.Context, req *notifyv1.UpdateSubscriptionRequest) (*notifyv1.UpdateSubscriptionResponse, error) {
	sub, err := s.svc.Update(ctx, req.GetId(), req.GetEventTypes(), req.GetTarget())
	if err != nil {
		return nil, toStatus(err)
	}
	return &notifyv1.UpdateSubscriptionResponse{Subscription: toProto(sub)}, nil
}

func (s *Server) DeleteSubscription(ctx context.Context, req *notifyv1.DeleteSubscriptionRequest) (*notifyv1.DeleteSubscriptionResponse, error) {
	if err := s.svc.Delete(ctx, req.GetId()); err != nil {
		return nil, toStatus(err)
	}
	return &notifyv1.DeleteSubscriptionResponse{}, nil
}
