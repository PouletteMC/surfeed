package capture

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/PouletteMC/surfeed/internal/change"
	"github.com/PouletteMC/surfeed/internal/versionstamp"
)

// rawChange mirrors the shape of one entry in SHOW CHANGES' "changes" array.
// Only "update" and "delete" are populated for data changes; other keys
// (e.g. define_table, define_field) show up for schema changes, which
// surfeed intentionally ignores — replicas get schema via EXPORT/IMPORT on
// resync, not incrementally, keeping apply's write surface to plain
// data upserts/deletes.
type rawChange struct {
	Update json.RawMessage `json:"update,omitempty"`
	Delete json.RawMessage `json:"delete,omitempty"`
}

// parseRawChange turns one SHOW CHANGES entry into zero or one wire Events.
// A nil, nil result means the entry was a schema change and should be
// skipped.
func parseRawChange(table string, vs versionstamp.T, raw json.RawMessage, observedAt time.Time) (*change.Event, error) {
	var rc rawChange
	if err := json.Unmarshal(raw, &rc); err != nil {
		return nil, fmt.Errorf("decoding change entry: %w", err)
	}

	switch {
	case rc.Update != nil:
		id, content, err := extractIDAndDropField(rc.Update, "id")
		if err != nil {
			return nil, fmt.Errorf("update entry: %w", err)
		}
		return &change.Event{
			Table:        table,
			Op:           change.OpUpsert,
			RecordID:     id,
			Versionstamp: vs,
			CommittedAt:  observedAt,
			Content:      content,
		}, nil

	case rc.Delete != nil:
		id, _, err := extractIDAndDropField(rc.Delete, "id")
		if err != nil {
			return nil, fmt.Errorf("delete entry: %w", err)
		}
		return &change.Event{
			Table:        table,
			Op:           change.OpDelete,
			RecordID:     id,
			Versionstamp: vs,
			CommittedAt:  observedAt,
		}, nil

	default:
		return nil, nil
	}
}

// extractIDAndDropField pulls the "id" string field out of a change
// object and returns the remaining fields re-marshaled (for use as MERGE
// content, where re-setting "id" is unnecessary and best avoided).
func extractIDAndDropField(obj json.RawMessage, idField string) (id string, rest json.RawMessage, err error) {
	var m map[string]json.RawMessage
	if err := json.Unmarshal(obj, &m); err != nil {
		return "", nil, err
	}
	idRaw, ok := m[idField]
	if !ok {
		return "", nil, fmt.Errorf("missing %q field", idField)
	}
	if err := json.Unmarshal(idRaw, &id); err != nil {
		return "", nil, fmt.Errorf("decoding %q field: %w", idField, err)
	}
	delete(m, idField)
	rest, err = json.Marshal(m)
	if err != nil {
		return "", nil, err
	}
	return id, rest, nil
}
