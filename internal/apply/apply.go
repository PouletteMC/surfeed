// Package apply implements the replica-side half of surfeed: consuming a
// durable per-replica JetStream cursor and applying changes to a local
// SurrealDB instance idempotently and in versionstamp order.
package apply

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/PouletteMC/surfeed/internal/change"
	"github.com/PouletteMC/surfeed/internal/config"
	"github.com/PouletteMC/surfeed/internal/metrics"
	"github.com/PouletteMC/surfeed/internal/natsutil"
	"github.com/PouletteMC/surfeed/internal/resync"
	"github.com/PouletteMC/surfeed/internal/surreal"
	"github.com/PouletteMC/surfeed/internal/versionstamp"
)

// Runner drives one apply process for one replica.
type Runner struct {
	cfg     *config.ApplyConfig
	log     *slog.Logger
	replica *surreal.Client
	js      jetstream.JetStream
	metrics *metrics.Apply

	// skipBelow: events at or below this versionstamp are already
	// reflected in the last applied resync snapshot and should be acked
	// without writing — reprocessing them would be safe (idempotent) but
	// wasteful, and for deletes-before-create edge cases around a resync
	// boundary, skipping is also strictly correct since the snapshot is
	// authoritative for anything at or before its marker.
	skipBelow           versionstamp.T
	lastResyncObjectKey string

	// In-memory watermark, flushed to the replica's own _surfeed_meta
	// table periodically (not per-event) to avoid doubling write volume
	// on the replica for observability bookkeeping.
	lastApplied    versionstamp.T
	lastAppliedAt  time.Time
	watermarkDirty bool
}

// Run connects to the local replica SurrealDB and NATS, ensures this
// replica's durable consumer exists, restores watermark state, and
// consumes until ctx is cancelled.
func Run(ctx context.Context, cfg *config.ApplyConfig, log *slog.Logger, m *metrics.Apply) error {
	replica := surreal.New(cfg.Surreal)

	if err := replica.EnsureNamespaceDatabase(ctx); err != nil {
		return fmt.Errorf("apply: ensuring replica namespace/database: %w", err)
	}
	if err := replica.EnsureTable(ctx, resync.MetaTable); err != nil {
		return fmt.Errorf("apply: ensuring replica metadata table: %w", err)
	}

	nc, js, err := natsutil.Connect(cfg.NATS, "surfeed-apply-"+cfg.ReplicaID, log)
	if err != nil {
		return err
	}
	defer nc.Close()

	stream, err := natsutil.EnsureStream(ctx, js, cfg.NATS.Stream, cfg.NATS.SubjectPrefix)
	if err != nil {
		return err
	}
	cons, err := natsutil.EnsureConsumer(ctx, stream, cfg.ReplicaID)
	if err != nil {
		return err
	}

	r := &Runner{cfg: cfg, log: log, replica: replica, js: js, metrics: m}
	if err := r.loadWatermark(ctx); err != nil {
		return fmt.Errorf("apply: loading watermark: %w", err)
	}
	log.Info("apply started", "replica_id", cfg.ReplicaID, "skip_below", uint64(r.skipBelow))

	flushTicker := time.NewTicker(5 * time.Second)
	defer flushTicker.Stop()
	queueTicker := time.NewTicker(10 * time.Second)
	defer queueTicker.Stop()
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-flushTicker.C:
				if err := r.flushWatermarkIfDirty(ctx); err != nil {
					log.Error("failed to persist watermark", "error", err)
				}
			case <-queueTicker.C:
				if info, err := cons.Info(ctx); err == nil {
					m.QueueDepth.Set(float64(info.NumPending))
				}
			}
		}
	}()

	msgs, err := cons.Messages()
	if err != nil {
		return fmt.Errorf("apply: starting consumer: %w", err)
	}
	defer msgs.Stop()

	for {
		msg, err := msgs.Next()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			log.Error("consumer error, retrying", "error", err)
			continue
		}
		r.handle(ctx, msg)
	}
}

// handle processes one message. Failures are logged loudly and the message
// is NAK'd with a delay for redelivery — apply never advances past a
// failure, preserving versionstamp order (MaxAckPending=1 on the consumer
// guarantees only one message is in flight at a time).
func (r *Runner) handle(ctx context.Context, msg jetstream.Msg) {
	kind := msg.Headers().Get(change.KindHeader)
	var err error
	switch kind {
	case change.KindResync:
		err = r.handleResync(ctx, msg)
	default:
		err = r.handleChange(ctx, msg)
	}

	if err != nil {
		r.metrics.ApplyErrors.Inc()
		r.log.Error("failed to apply message, will retry", "kind", kind, "error", err)
		if nakErr := msg.NakWithDelay(3 * time.Second); nakErr != nil {
			r.log.Error("failed to NAK message", "error", nakErr)
		}
		return
	}
	if ackErr := msg.Ack(); ackErr != nil {
		r.log.Error("failed to ack message after successful apply", "error", ackErr)
	}
}

func (r *Runner) handleChange(ctx context.Context, msg jetstream.Msg) error {
	var ev change.Event
	if err := json.Unmarshal(msg.Data(), &ev); err != nil {
		return fmt.Errorf("decoding change event: %w", err)
	}

	if ev.Versionstamp <= r.skipBelow {
		r.metrics.SkippedApplied.Inc()
		r.log.Debug("skipping change already covered by resync snapshot", "table", ev.Table, "versionstamp", uint64(ev.Versionstamp))
		return nil
	}

	var ql string
	switch ev.Op {
	case change.OpUpsert:
		ql = fmt.Sprintf("UPSERT %s MERGE %s;", ev.RecordID, string(ev.Content))
	case change.OpDelete:
		ql = fmt.Sprintf("DELETE %s;", ev.RecordID)
	default:
		return fmt.Errorf("unknown op %q", ev.Op)
	}
	if _, err := r.replica.Query(ctx, ql); err != nil {
		return fmt.Errorf("applying %s %s: %w", ev.Op, ev.RecordID, err)
	}

	r.lastApplied = ev.Versionstamp
	r.lastAppliedAt = ev.CommittedAt
	r.watermarkDirty = true
	r.metrics.LagSeconds.Set(time.Since(ev.CommittedAt).Seconds())
	r.metrics.EventsApplied.WithLabelValues(ev.Table, string(ev.Op)).Inc()
	return nil
}

// handleResync fetches the snapshot from the JetStream object store,
// destructively replaces the replica's database contents, and advances
// skipBelow. It's idempotent on the object key: redelivery of the same
// control message (or replaying it after a crash) is a safe no-op once the
// snapshot has been applied.
func (r *Runner) handleResync(ctx context.Context, msg jetstream.Msg) error {
	var control change.ResyncControl
	if err := json.Unmarshal(msg.Data(), &control); err != nil {
		return fmt.Errorf("decoding resync control message: %w", err)
	}

	if control.ObjectKey == r.lastResyncObjectKey {
		r.skipBelow = versionstamp.Max(r.skipBelow, control.MarkerVersionstamp)
		return nil
	}

	r.log.Warn("CRITICAL: applying full resync snapshot — replica data will be replaced",
		"object_key", control.ObjectKey, "reason", control.Reason, "marker_versionstamp", uint64(control.MarkerVersionstamp))
	r.metrics.ResyncTotal.Inc()

	store, err := r.js.ObjectStore(ctx, r.cfg.NATS.SnapshotBucket)
	if err != nil {
		return fmt.Errorf("opening snapshot object store: %w", err)
	}
	obj, err := store.Get(ctx, control.ObjectKey)
	if err != nil {
		return fmt.Errorf("fetching snapshot %s: %w", control.ObjectKey, err)
	}
	data, err := io.ReadAll(obj)
	if err != nil {
		return fmt.Errorf("reading snapshot %s: %w", control.ObjectKey, err)
	}

	// Resync is a destructive full replace: appropriate (and required for
	// correctness) for a write-only DR replica, since IMPORT alone isn't
	// guaranteed idempotent against pre-existing rows the export doesn't
	// know about (e.g. rows deleted on the primary before this snapshot).
	if _, err := r.replica.Query(ctx, fmt.Sprintf("REMOVE DATABASE IF EXISTS %s;", surreal.QuoteIdent(r.cfg.Surreal.Database))); err != nil {
		return fmt.Errorf("clearing replica database before import: %w", err)
	}
	// REMOVE DATABASE deletes the database outright; /import doesn't
	// recreate it (it 200s with per-statement errors instead of failing
	// the request), so it must be redefined before importing into it.
	if err := r.replica.EnsureNamespaceDatabase(ctx); err != nil {
		return fmt.Errorf("recreating replica database before import: %w", err)
	}
	if err := r.replica.Import(ctx, bytes.NewReader(data)); err != nil {
		return fmt.Errorf("importing snapshot: %w", err)
	}

	r.skipBelow = control.MarkerVersionstamp
	r.lastResyncObjectKey = control.ObjectKey
	r.lastApplied = control.MarkerVersionstamp
	r.lastAppliedAt = control.TriggeredAt
	r.watermarkDirty = true
	// Persist immediately (not on the periodic flush) — this is the one
	// piece of state that must survive a crash right after import,
	// otherwise a restart would have no idea the snapshot was applied.
	return r.flushWatermarkIfDirty(ctx)
}

type watermarkRow struct {
	Versionstamp        versionstamp.T `json:"versionstamp"`
	SkipBelow           versionstamp.T `json:"skip_below"`
	LastResyncObjectKey string         `json:"last_resync_object_key"`
	UpdatedAt           time.Time      `json:"updated_at"`
}

func (r *Runner) loadWatermark(ctx context.Context) error {
	results, err := r.replica.Query(ctx, fmt.Sprintf("SELECT versionstamp, skip_below, last_resync_object_key, updated_at FROM %s:watermark;", resync.MetaTable))
	if err != nil {
		return err
	}
	var rows []watermarkRow
	if err := json.Unmarshal(results[0].Result, &rows); err != nil {
		return fmt.Errorf("decoding watermark row: %w", err)
	}
	if len(rows) == 0 {
		return nil
	}
	row := rows[0]
	r.skipBelow = row.SkipBelow
	r.lastResyncObjectKey = row.LastResyncObjectKey
	r.lastApplied = row.Versionstamp
	r.lastAppliedAt = row.UpdatedAt
	return nil
}

func (r *Runner) flushWatermarkIfDirty(ctx context.Context) error {
	if !r.watermarkDirty {
		return nil
	}
	keyLiteral, err := json.Marshal(r.lastResyncObjectKey)
	if err != nil {
		return err
	}
	ql := fmt.Sprintf(
		"UPSERT %s:watermark SET versionstamp = %d, skip_below = %d, last_resync_object_key = %s, updated_at = time::now();",
		resync.MetaTable, uint64(r.lastApplied), uint64(r.skipBelow), string(keyLiteral),
	)
	if _, err := r.replica.Query(ctx, ql); err != nil {
		return err
	}
	r.watermarkDirty = false
	return nil
}
