// Package resync implements the full EXPORT/IMPORT snapshot path used both
// to bootstrap a brand-new replica and to recover a replica whose capture
// cursor has fallen dangerously close to (or past) the change feed's
// retention window.
package resync

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/PouletteMC/surfeed/internal/change"
	"github.com/PouletteMC/surfeed/internal/surreal"
	"github.com/PouletteMC/surfeed/internal/versionstamp"
)

// MetaTable is the surfeed-owned bookkeeping table on the primary, used
// solely to pin down a safe resume versionstamp around each EXPORT. It's
// short-retention because it's only ever read back within seconds of being
// written.
const MetaTable = "_surfeed_meta"

const metaChangeFeedRetention = "1h"

// Trigger holds everything needed to run a resync against the primary and
// publish the resulting snapshot for replicas to pick up.
type Trigger struct {
	Primary        *surreal.Client
	JS             jetstream.JetStream
	SubjectPrefix  string
	SnapshotBucket string
	Logger         *slog.Logger
}

// EnsureMetaTable idempotently ensures the marker table has a change feed.
// Safe to call on every capture startup.
func (t *Trigger) EnsureMetaTable(ctx context.Context) error {
	return t.Primary.EnsureChangeFeed(ctx, MetaTable, metaChangeFeedRetention)
}

// Run performs one full resync: write+locate a marker versionstamp, EXPORT
// the primary, store the snapshot in the JetStream object store, and
// publish a ResyncControl message so replicas can pick it up in order
// relative to regular change events. It returns the marker versionstamp
// capture should resume streaming SINCE.
func (t *Trigger) Run(ctx context.Context, reason string) (versionstamp.T, error) {
	t.Logger.Warn("resync triggered", "reason", reason)

	marker, err := t.writeAndLocateMarker(ctx)
	if err != nil {
		return 0, fmt.Errorf("resync: locating marker versionstamp: %w", err)
	}
	t.Logger.Info("resync marker captured", "versionstamp", uint64(marker))

	var snapshot bytes.Buffer
	if err := t.Primary.Export(ctx, &snapshot); err != nil {
		return 0, fmt.Errorf("resync: exporting primary: %w", err)
	}
	t.Logger.Info("resync export complete", "bytes", snapshot.Len())

	store, err := t.JS.CreateOrUpdateObjectStore(ctx, jetstream.ObjectStoreConfig{
		Bucket: t.SnapshotBucket,
	})
	if err != nil {
		return 0, fmt.Errorf("resync: ensuring object store %s: %w", t.SnapshotBucket, err)
	}
	objectKey := fmt.Sprintf("snapshot-%d", uint64(marker))
	if _, err := store.PutBytes(ctx, objectKey, snapshot.Bytes()); err != nil {
		return 0, fmt.Errorf("resync: storing snapshot: %w", err)
	}
	t.Logger.Info("resync snapshot stored", "object_key", objectKey)

	control := change.ResyncControl{
		ObjectKey:          objectKey,
		MarkerVersionstamp: marker,
		TriggeredAt:        time.Now().UTC(),
		Reason:             reason,
	}
	if err := t.publishControl(ctx, control); err != nil {
		return 0, fmt.Errorf("resync: publishing control message: %w", err)
	}
	t.Logger.Warn("resync control message published; replicas will re-import on next poll",
		"object_key", objectKey, "marker_versionstamp", uint64(marker))

	return marker, nil
}

// writeAndLocateMarker writes a fresh marker record, then reads back its
// own change-feed entry to obtain a versionstamp guaranteed to precede (or
// equal) the upcoming EXPORT snapshot's cutoff.
func (t *Trigger) writeAndLocateMarker(ctx context.Context) (versionstamp.T, error) {
	if _, err := t.Primary.Query(ctx, fmt.Sprintf("UPSERT %s:resync_marker SET at = time::now();", MetaTable)); err != nil {
		return 0, err
	}
	entries, err := t.Primary.ShowChanges(ctx, MetaTable, versionstamp.Zero, 10000)
	if err != nil {
		return 0, err
	}
	if len(entries) == 0 {
		return 0, fmt.Errorf("no change-feed entries found for %s after writing marker", MetaTable)
	}
	var max versionstamp.T
	for _, e := range entries {
		max = versionstamp.Max(max, e.Versionstamp)
	}
	return max, nil
}

func (t *Trigger) publishControl(ctx context.Context, control change.ResyncControl) error {
	data, err := json.Marshal(control)
	if err != nil {
		return err
	}
	msg := &nats.Msg{
		Subject: change.Subject(t.SubjectPrefix, change.ControlTable),
		Data:    data,
		Header:  nats.Header{change.KindHeader: []string{change.KindResync}},
	}
	_, err = t.JS.PublishMsg(ctx, msg, jetstream.WithMsgID(control.MsgID()))
	return err
}
