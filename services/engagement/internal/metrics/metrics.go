package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	HttpRequestsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "http_requests_total",
			Help: "Total number of HTTP requests",
		},
		[]string{"method", "path", "status"},
	)

	HttpRequestDuration = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "http_request_duration_seconds",
			Help:    "Duration of HTTP requests",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"method", "path"},
	)

	EventsPublishedTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "events_published_total",
			Help: "Total number of events published to Kafka",
		},
		[]string{"event_type"},
	)

	OutboxQueueSize = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "outbox_queue_size",
			Help: "Current number of unpublished outbox records",
		},
	)
	// для engagement
	EventsProcessedTotal = promauto.NewCounterVec(...)
LikeCountGauge = promauto.NewGaugeVec(...)
)