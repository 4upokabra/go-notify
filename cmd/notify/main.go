// go-notify: subscriptions API (REST + gRPC) and a Kafka consumer that turns
// events into Telegram / webhook notifications.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	notifyv1 "github.com/4upokabra/go-notify/gen/notify/v1"
	"github.com/4upokabra/go-notify/internal/config"
	"github.com/4upokabra/go-notify/internal/consumer"
	"github.com/4upokabra/go-notify/internal/grpcapi"
	"github.com/4upokabra/go-notify/internal/httpapi"
	"github.com/4upokabra/go-notify/internal/notify"
	"github.com/4upokabra/go-notify/internal/retry"
	"github.com/4upokabra/go-notify/internal/sender"
	"github.com/4upokabra/go-notify/internal/store"
	"github.com/4upokabra/go-notify/internal/subscription"
	"github.com/4upokabra/go-notify/internal/telemetry"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(log); err != nil {
		log.Error("fatal", "error", err)
		os.Exit(1)
	}
}

func migrateWithRetry(ctx context.Context, dsn string, log *slog.Logger) error {
	var err error
	for attempt := 1; attempt <= 30; attempt++ {
		if err = store.Migrate(ctx, dsn); err == nil {
			return nil
		}
		log.Info("waiting for Postgres", "attempt", attempt, "error", err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
	return fmt.Errorf("migrate: %w", err)
}

func run(log *slog.Logger) error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	// SIGTERM (Kubernetes) or Ctrl+C cancels ctx; everything below stops from it.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	shutdownTracing, err := telemetry.SetupTracing(ctx, cfg.OTLPEndpoint, "go-notify")
	if err != nil {
		return err
	}
	if err := migrateWithRetry(ctx, cfg.DatabaseURL, log); err != nil {
		return err
	}
	pg, err := store.NewPostgres(ctx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer pg.Close()

	svc := subscription.NewService(pg)
	client := &http.Client{Timeout: cfg.SendTimeout, Transport: otelhttp.NewTransport(http.DefaultTransport)}
	dlq := consumer.NewKafkaDLQ(cfg.KafkaBrokers, cfg.DLQTopic)
	defer dlq.Close()
	policy := retry.Policy{MaxAttempts: cfg.MaxAttempts, Base: cfg.RetryBase, Max: cfg.RetryMax}

	processor := &notify.Processor{
		Store: pg,
		Sender: sender.Router{
			Telegram: sender.Telegram{Client: client, BaseURL: cfg.TelegramBaseURL, Token: cfg.TelegramToken},
			Webhook:  sender.Webhook{Client: client, Secret: cfg.WebhookSecret},
		},
		DLQ:         dlq,
		Policy:      policy,
		SendTimeout: cfg.SendTimeout,
		Parallel:    4,
		Log:         log,
	}
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        cfg.KafkaBrokers,
		GroupID:        cfg.KafkaGroup,
		Topic:          cfg.KafkaTopic,
		MinBytes:       1,
		MaxBytes:       10 << 20,
		CommitInterval: 0, // synchronous commit after each processed message
		StartOffset:    kafka.FirstOffset,
	})
	cons := &consumer.Consumer{
		Reader: reader, Handler: processor, DLQ: dlq, Workers: cfg.Workers,
		Backoff: policy, Grace: cfg.ShutdownTimeout / 2, Log: log,
	}

	httpSrv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           otelhttp.NewHandler(httpapi.NewRouter(svc, pg.Ping, log), "http"),
		ReadHeaderTimeout: 5 * time.Second,
	}
	grpcSrv := grpc.NewServer(grpc.StatsHandler(otelgrpc.NewServerHandler()))
	notifyv1.RegisterSubscriptionServiceServer(grpcSrv, grpcapi.NewServer(svc))
	healthSrv := health.NewServer()
	healthpb.RegisterHealthServer(grpcSrv, healthSrv)
	reflection.Register(grpcSrv) // grpcurl works without .proto files

	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		log.Info("http listening", "addr", cfg.HTTPAddr)
		if err := httpSrv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	})
	g.Go(func() error {
		lis, err := net.Listen("tcp", cfg.GRPCAddr)
		if err != nil {
			return err
		}
		log.Info("grpc listening", "addr", cfg.GRPCAddr)
		return grpcSrv.Serve(lis)
	})
	g.Go(func() error { return cons.Run(gctx) })
	g.Go(func() error { consumer.ReportLag(gctx, reader, 5*time.Second); return nil })
	g.Go(func() error {
		<-gctx.Done()
		log.Info("shutting down")
		healthSrv.Shutdown() // gRPC health: NOT_SERVING
		// gctx is already cancelled: keep its values, drop the cancellation, add a deadline.
		shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(gctx), cfg.ShutdownTimeout)
		defer cancel()
		err := httpSrv.Shutdown(shutdownCtx) // stops accepting, waits for in-flight requests
		grpcSrv.GracefulStop()
		return err
	})
	err = g.Wait()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return errors.Join(err, shutdownTracing(shutdownCtx))
}
