// Package change defines the wire format for a single replicated change,
// as published to JetStream by capture and consumed by apply.
package change

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/PouletteMC/surfeed/internal/versionstamp"
)

// Op is the kind of change a record underwent.
type Op string

const (
	// OpUpsert covers both CREATE and UPDATE: SurrealDB's change feed
	// represents both as an "update" content entry, which is exactly the
	// upsert-by-ID semantics required for idempotent, redelivery-safe
	// apply (UPSERT ... MERGE is a safe no-op when replayed).
	OpUpsert Op = "upsert"
	OpDelete Op = "delete"
)

// Event is one change-feed entry, ready to publish to / consume from JetStream.
type Event struct {
	Table string `json:"table"`
	Op    Op     `json:"op"`
	// RecordID is the full record pointer exactly as SurrealDB serialized
	// it (e.g. "orders:abc123", or "orders:⟨has spaces⟩" for ids needing
	// escaping) — taken verbatim from the change feed's own JSON and
	// spliced directly as a statement target, rather than parsed apart and
	// reassembled. SurrealDB's own serialization is already valid
	// SurrealQL syntax for referring to the record, so re-deriving it via
	// string surgery would only add a way to get the escaping wrong.
	// Applying is always keyed on this, never on stream position, so
	// redelivery is a safe no-op.
	RecordID     string         `json:"record_id"`
	Versionstamp versionstamp.T `json:"versionstamp"`
	// CommittedAt is capture's wall-clock time when it observed this change
	// (i.e. poll time on the primary), not an exact commit timestamp. It's
	// the basis for lag/retention-gap math, since versionstamps themselves
	// are opaque counters with no direct relationship to wall-clock time.
	CommittedAt time.Time `json:"committed_at"`
	// Content holds the fields to MERGE for OpUpsert; nil for OpDelete.
	Content json.RawMessage `json:"content,omitempty"`
}

// MsgID returns a stable, content-addressed NATS message ID used for
// stream-level deduplication (Nats-Msg-Id header), so republishing an
// overlapping SINCE range after a capture restart is deduped by JetStream
// itself, in addition to apply-side idempotency.
func (e Event) MsgID() string {
	return fmt.Sprintf("%s:%d", e.Table, e.Versionstamp)
}

// Subject returns the JetStream publish subject for this event's table.
func Subject(subjectPrefix, table string) string {
	return subjectPrefix + "." + table
}

// ControlTable is the pseudo-table used for control-plane messages (e.g.
// resync signals) published into the same stream/subject-space as regular
// change events, so a single ordered consumer sees both in the order
// capture emitted them.
const ControlTable = "_control"

// KindHeader is the NATS message header apply uses to distinguish a
// regular change event from a control message without guessing from
// JSON shape.
const KindHeader = "Surfeed-Kind"

const (
	KindChange = "change"
	KindResync = "resync"
)

// ResyncControl signals replicas that a full EXPORT/IMPORT resync snapshot
// is available and, once applied, it's safe to skip any change event with
// a versionstamp at or below MarkerVersionstamp — it's already reflected
// in the snapshot.
type ResyncControl struct {
	// ObjectKey is the key in the JetStream Object Store bucket holding
	// the EXPORT snapshot bytes.
	ObjectKey string `json:"object_key"`
	// MarkerVersionstamp is captured via a write to a dedicated metadata
	// record immediately before EXPORT runs, then read back from that
	// record's own change-feed entry. Because the metadata write commits
	// strictly before EXPORT starts, EXPORT is guaranteed to include it —
	// making this versionstamp a safe lower bound: anything at or below
	// it is already in the snapshot, even though EXPORT and the
	// marker-versionstamp lookup are two separate, non-atomic requests.
	MarkerVersionstamp versionstamp.T `json:"marker_versionstamp"`
	TriggeredAt        time.Time      `json:"triggered_at"`
	Reason             string         `json:"reason"`
}

// MsgID makes resync control messages deduplicate on their object key —
// republishing the same snapshot pointer is a safe no-op.
func (r ResyncControl) MsgID() string {
	return "resync:" + r.ObjectKey
}
