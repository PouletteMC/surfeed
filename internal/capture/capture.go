// Package capture implements the primary-side half of surfeed: polling
// SurrealDB change feeds and publishing changes to JetStream in
// versionstamp order.
//
// Capture deliberately never hooks the primary's write path — it's a
// separate polling loop reading SHOW CHANGES on an interval, so it can
// never add latency to an application write.
package capture

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sort"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/PouletteMC/surfeed/internal/change"
	"github.com/PouletteMC/surfeed/internal/config"
	"github.com/PouletteMC/surfeed/internal/metrics"
	"github.com/PouletteMC/surfeed/internal/natsutil"
	"github.com/PouletteMC/surfeed/internal/resync"
	"github.com/PouletteMC/surfeed/internal/surreal"
	"github.com/PouletteMC/surfeed/internal/versionstamp"
)

// entry pairs a SHOW CHANGES result entry with the table it came from, so
// entries from different tables can be merged into one globally ordered
// batch before publishing — versionstamps are global across a database's
// tables, so this merge is what makes single-writer global ordering work
// without per-key partitioning.
type entry struct {
	table string
	e     surreal.ShowChangesEntry
}

// Runner drives one capture process.
type Runner struct {
	cfg     *config.CaptureConfig
	log     *slog.Logger
	primary *surreal.Client
	js      jetstream.JetStream
	trig    *resync.Trigger
	metrics *metrics.Capture

	cursor      map[string]versionstamp.T
	lastCapture map[string]time.Time // wall-clock time of the last successfully captured change, per table
}

// Run connects to the primary and NATS, ensures the stream exists, seeds
// per-table cursors from JetStream's own state, and polls until ctx is
// cancelled.
func Run(ctx context.Context, cfg *config.CaptureConfig, log *slog.Logger, m *metrics.Capture) error {
	primary := surreal.New(cfg.Primary)

	nc, js, err := natsutil.Connect(cfg.NATS, "surfeed-capture", log)
	if err != nil {
		return err
	}
	defer nc.Close()

	if err := primary.EnsureNamespaceDatabase(ctx); err != nil {
		return fmt.Errorf("capture: ensuring primary namespace/database: %w", err)
	}

	if _, err := natsutil.EnsureStream(ctx, js, cfg.NATS.Stream, cfg.NATS.SubjectPrefix); err != nil {
		return err
	}

	trig := &resync.Trigger{
		Primary:        primary,
		JS:             js,
		SubjectPrefix:  cfg.NATS.SubjectPrefix,
		SnapshotBucket: cfg.NATS.SnapshotBucket,
		Logger:         log,
	}
	if err := trig.EnsureMetaTable(ctx); err != nil {
		return fmt.Errorf("capture: ensuring resync metadata table: %w", err)
	}

	r := &Runner{
		cfg:         cfg,
		log:         log,
		primary:     primary,
		js:          js,
		trig:        trig,
		metrics:     m,
		cursor:      make(map[string]versionstamp.T, len(cfg.Tables)),
		lastCapture: make(map[string]time.Time, len(cfg.Tables)),
	}
	if err := r.seedCursors(ctx); err != nil {
		return fmt.Errorf("capture: seeding cursors: %w", err)
	}

	log.Info("capture started", "tables", cfg.Tables, "poll_interval", cfg.PollInterval.String())

	ticker := time.NewTicker(cfg.PollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if err := r.checkRetentionGap(ctx); err != nil {
				log.Error("retention-gap check/resync failed", "error", err)
			}
			if err := r.pollOnce(ctx); err != nil {
				m.PollErrors.Inc()
				log.Error("poll cycle failed", "error", err)
			}
		}
	}
}

// seedCursors resumes each table from the last message JetStream has on
// record for it, so a capture restart never re-derives state from local
// disk — the stream itself is the durable source of truth.
func (r *Runner) seedCursors(ctx context.Context) error {
	for _, table := range r.cfg.Tables {
		subject := change.Subject(r.cfg.NATS.SubjectPrefix, table)
		data, ok, err := natsutil.LastMsgOnSubject(ctx, r.js, r.cfg.NATS.Stream, subject)
		if err != nil {
			return err
		}
		if !ok {
			r.cursor[table] = versionstamp.Zero
			r.lastCapture[table] = time.Now()
			continue
		}
		var ev change.Event
		if err := json.Unmarshal(data, &ev); err != nil {
			return fmt.Errorf("decoding last message for %s: %w", table, err)
		}
		r.cursor[table] = ev.Versionstamp
		r.lastCapture[table] = ev.CommittedAt
		r.log.Info("resumed table cursor", "table", table, "versionstamp", uint64(ev.Versionstamp), "age", time.Since(ev.CommittedAt).String())
	}
	return nil
}

// checkRetentionGap triggers a full resync if any table's watermark age
// has crossed the configured safety threshold — meaning SHOW CHANGES SINCE
// our cursor risks (or has already started) returning a gap because the
// change feed pruned data we haven't captured yet.
func (r *Runner) checkRetentionGap(ctx context.Context) error {
	threshold := time.Duration(float64(r.cfg.Retention.Window) * r.cfg.Retention.SafetyFactor)
	var worst time.Duration
	var worstTable string
	for _, table := range r.cfg.Tables {
		age := time.Since(r.lastCapture[table])
		r.metrics.WatermarkAgeSeconds.WithLabelValues(table).Set(age.Seconds())
		if age > worst {
			worst, worstTable = age, table
		}
	}
	if worst <= threshold {
		return nil
	}

	r.log.Warn("CRITICAL: capture watermark age exceeds retention safety threshold, triggering full resync",
		"table", worstTable, "age", worst.String(), "threshold", threshold.String(), "retention_window", r.cfg.Retention.Window.String())
	r.metrics.ResyncTotal.Inc()

	marker, err := r.trig.Run(ctx, fmt.Sprintf("watermark age %s exceeded safety threshold %s (table=%s)", worst, threshold, worstTable))
	if err != nil {
		return err
	}
	now := time.Now()
	for _, table := range r.cfg.Tables {
		r.cursor[table] = marker
		r.lastCapture[table] = now
	}
	return nil
}

// pollOnce fetches new changes for every table, merges them into global
// versionstamp order, and publishes them.
func (r *Runner) pollOnce(ctx context.Context) error {
	now := time.Now()
	var entries []entry
	for _, table := range r.cfg.Tables {
		got, err := r.primary.ShowChanges(ctx, table, r.cursor[table], 1000)
		if err != nil {
			return fmt.Errorf("SHOW CHANGES for %s: %w", table, err)
		}
		// A successful call — even one returning zero entries — proves the
		// change feed has nothing between our cursor and now that we
		// failed to see, so it resets watermark age. Only a failed call
		// (primary unreachable, etc.) should let age grow: an idle table
		// with no writes is not a retention-gap risk, and treating it as
		// one would trigger an unbounded resync loop whenever writes stop.
		r.lastCapture[table] = now
		for _, e := range got {
			entries = append(entries, entry{table: table, e: e})
		}
	}
	if len(entries) == 0 {
		return nil
	}

	// Stable sort: entries within the same table already arrive in
	// versionstamp order from SurrealDB, so a stable sort preserves that
	// while merging tables into one globally ordered sequence.
	sort.SliceStable(entries, func(i, j int) bool {
		return entries[i].e.Versionstamp < entries[j].e.Versionstamp
	})

	for _, en := range entries {
		for _, raw := range en.e.Changes {
			ev, err := parseRawChange(en.table, en.e.Versionstamp, raw, now)
			if err != nil {
				return fmt.Errorf("parsing change for %s: %w", en.table, err)
			}
			if ev == nil {
				continue // schema change entry, not a data change
			}
			if err := r.publish(ctx, *ev); err != nil {
				return fmt.Errorf("publishing change for %s: %w", en.table, err)
			}
			r.metrics.EventsPublished.WithLabelValues(en.table, string(ev.Op)).Inc()
		}
		// Advance the cursor only after every event derived from this
		// entry has been durably published, so a mid-batch failure
		// doesn't skip past unpublished changes on the next poll.
		r.cursor[en.table] = en.e.Versionstamp
		r.lastCapture[en.table] = now
	}
	return nil
}

func (r *Runner) publish(ctx context.Context, ev change.Event) error {
	data, err := json.Marshal(ev)
	if err != nil {
		return err
	}
	msg := &nats.Msg{
		Subject: change.Subject(r.cfg.NATS.SubjectPrefix, ev.Table),
		Data:    data,
		Header:  nats.Header{change.KindHeader: []string{change.KindChange}},
	}
	_, err = r.js.PublishMsg(ctx, msg, jetstream.WithMsgID(ev.MsgID()))
	return err
}
