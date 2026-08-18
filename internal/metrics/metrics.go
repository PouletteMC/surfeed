// Package metrics exposes surfeed's Prometheus metrics.
package metrics

import (
	"context"
	"errors"
	"log/slog"
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Capture holds the metrics emitted by `surfeed capture`.
type Capture struct {
	reg *prometheus.Registry

	WatermarkAgeSeconds *prometheus.GaugeVec
	EventsPublished     *prometheus.CounterVec
	PollErrors          prometheus.Counter
	ResyncTotal         prometheus.Counter
}

// NewCapture builds and registers capture-side metrics.
func NewCapture() *Capture {
	reg := prometheus.NewRegistry()
	c := &Capture{
		reg: reg,
		WatermarkAgeSeconds: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: "surfeed", Subsystem: "capture", Name: "watermark_age_seconds",
			Help: "Age of the most recently captured change per table, vs retention window risk.",
		}, []string{"table"}),
		EventsPublished: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "surfeed", Subsystem: "capture", Name: "events_published_total",
			Help: "Change events published to JetStream.",
		}, []string{"table", "op"}),
		PollErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "surfeed", Subsystem: "capture", Name: "poll_errors_total",
			Help: "Failed SHOW CHANGES poll cycles.",
		}),
		ResyncTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "surfeed", Subsystem: "capture", Name: "resync_total",
			Help: "Full EXPORT/IMPORT resyncs triggered due to retention-gap risk.",
		}),
	}
	reg.MustRegister(c.WatermarkAgeSeconds, c.EventsPublished, c.PollErrors, c.ResyncTotal)
	return c
}

// Serve runs the Prometheus HTTP exporter until ctx is cancelled.
func (c *Capture) Serve(ctx context.Context, addr string, log *slog.Logger) error {
	return serve(ctx, addr, c.reg, log)
}

// Apply holds the metrics emitted by `surfeed apply`.
type Apply struct {
	reg *prometheus.Registry

	LagSeconds     prometheus.Gauge
	QueueDepth     prometheus.Gauge
	EventsApplied  *prometheus.CounterVec
	ApplyErrors    prometheus.Counter
	ResyncTotal    prometheus.Counter
	SkippedApplied prometheus.Counter
}

// NewApply builds and registers apply-side metrics for one replica process.
func NewApply(replicaID string) *Apply {
	reg := prometheus.NewRegistry()
	labels := prometheus.Labels{"replica": replicaID}
	a := &Apply{
		reg: reg,
		LagSeconds: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "surfeed", Subsystem: "apply", Name: "lag_seconds",
			Help: "Age of the last applied change's capture timestamp.", ConstLabels: labels,
		}),
		QueueDepth: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "surfeed", Subsystem: "apply", Name: "queue_depth",
			Help: "Pending (unacked) messages on this replica's durable consumer.", ConstLabels: labels,
		}),
		EventsApplied: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "surfeed", Subsystem: "apply", Name: "events_applied_total",
			Help: "Change events successfully applied.", ConstLabels: labels,
		}, []string{"table", "op"}),
		ApplyErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "surfeed", Subsystem: "apply", Name: "errors_total",
			Help: "Errors applying a change or resync snapshot.", ConstLabels: labels,
		}),
		ResyncTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "surfeed", Subsystem: "apply", Name: "resync_total",
			Help: "Full EXPORT/IMPORT resyncs applied.", ConstLabels: labels,
		}),
		SkippedApplied: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "surfeed", Subsystem: "apply", Name: "events_skipped_total",
			Help: "Change events skipped because a later resync snapshot already covers them.", ConstLabels: labels,
		}),
	}
	reg.MustRegister(a.LagSeconds, a.QueueDepth, a.EventsApplied, a.ApplyErrors, a.ResyncTotal, a.SkippedApplied)
	return a
}

// Serve runs the Prometheus HTTP exporter until ctx is cancelled.
func (a *Apply) Serve(ctx context.Context, addr string, log *slog.Logger) error {
	return serve(ctx, addr, a.reg, log)
}

func serve(ctx context.Context, addr string, reg *prometheus.Registry, log *slog.Logger) error {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	srv := &http.Server{Addr: addr, Handler: mux}

	errCh := make(chan error, 1)
	go func() {
		log.Info("metrics server listening", "addr", addr)
		errCh <- srv.ListenAndServe()
	}()

	select {
	case <-ctx.Done():
		return srv.Close()
	case err := <-errCh:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}
}
