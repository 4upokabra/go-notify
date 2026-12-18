// Package config reads settings from environment variables (12-factor).
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	HTTPAddr        string
	GRPCAddr        string
	DatabaseURL     string
	KafkaBrokers    []string
	KafkaTopic      string
	KafkaGroup      string
	DLQTopic        string
	Workers         int
	MaxAttempts     int
	RetryBase       time.Duration
	RetryMax        time.Duration
	SendTimeout     time.Duration
	TelegramToken   string
	TelegramBaseURL string
	WebhookSecret   string
	OTLPEndpoint    string // empty: tracing off
	ShutdownTimeout time.Duration
}

func Load() (Config, error) {
	c := Config{
		HTTPAddr:        env("HTTP_ADDR", ":8080"),
		GRPCAddr:        env("GRPC_ADDR", ":9090"),
		DatabaseURL:     env("DATABASE_URL", "postgres://notify:notify@localhost:5432/notify?sslmode=disable"),
		KafkaBrokers:    strings.Split(env("KAFKA_BROKERS", "localhost:9092"), ","),
		KafkaTopic:      env("KAFKA_TOPIC", "events"),
		KafkaGroup:      env("KAFKA_GROUP", "go-notify"),
		DLQTopic:        env("KAFKA_DLQ_TOPIC", "events.dlq"),
		TelegramToken:   env("TELEGRAM_TOKEN", ""),
		TelegramBaseURL: env("TELEGRAM_BASE_URL", "https://api.telegram.org"),
		WebhookSecret:   env("WEBHOOK_SECRET", ""),
		OTLPEndpoint:    env("OTEL_EXPORTER_OTLP_ENDPOINT", ""),
	}
	var err error
	if c.Workers, err = envInt("WORKERS", 8); err != nil {
		return c, err
	}
	if c.MaxAttempts, err = envInt("MAX_ATTEMPTS", 5); err != nil {
		return c, err
	}
	durations := []struct {
		target *time.Duration
		key    string
		def    time.Duration
	}{
		{&c.RetryBase, "RETRY_BASE", 200 * time.Millisecond},
		{&c.RetryMax, "RETRY_MAX", 10 * time.Second},
		{&c.SendTimeout, "SEND_TIMEOUT", 5 * time.Second},
		{&c.ShutdownTimeout, "SHUTDOWN_TIMEOUT", 20 * time.Second},
	}
	for _, d := range durations {
		if *d.target, err = envDuration(d.key, d.def); err != nil {
			return c, err
		}
	}
	if c.Workers < 1 || c.MaxAttempts < 1 {
		return c, fmt.Errorf("WORKERS and MAX_ATTEMPTS must be positive")
	}
	return c, nil
}

func env(key, def string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return def
}

func envInt(key string, def int) (int, error) {
	v := env(key, "")
	if v == "" {
		return def, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", key, err)
	}
	return n, nil
}

func envDuration(key string, def time.Duration) (time.Duration, error) {
	v := env(key, "")
	if v == "" {
		return def, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", key, err)
	}
	return d, nil
}
