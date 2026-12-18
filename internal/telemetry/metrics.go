// Package telemetry: Prometheus metrics and OpenTelemetry tracing.
package telemetry

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	EventsProcessed = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "notify_events_total",
		Help: "Kafka messages handled, by result: ok, invalid (sent to DLQ), retry (infrastructure error).",
	}, []string{"result"})

	Notifications = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "notify_notifications_total",
		Help: "Notifications by channel and outcome: sent, failed, duplicate.",
	}, []string{"channel", "outcome"})

	SendDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "notify_send_duration_seconds",
		Help:    "Delivery time including retries.",
		Buckets: prometheus.ExponentialBuckets(0.005, 2, 14),
	}, []string{"channel"})

	SendAttempts = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "notify_send_attempts",
		Help:    "Attempts needed per notification.",
		Buckets: []float64{1, 2, 3, 4, 5, 8},
	})

	DeadLetters = promauto.NewCounter(prometheus.CounterOpts{
		Name: "notify_dead_letters_total",
		Help: "Messages published to the dead letter topic.",
	})

	ConsumerLag = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "notify_consumer_lag",
		Help: "Messages behind the end of the topic, as reported by the Kafka reader.",
	})

	HTTPRequests = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "notify_http_requests_total",
		Help: "HTTP API requests.",
	}, []string{"method", "route", "status"})
)
