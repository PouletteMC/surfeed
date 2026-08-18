package capture

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/PouletteMC/surfeed/internal/change"
)

// These fixtures are verbatim shapes captured from a real SurrealDB 3.1.4
// SHOW CHANGES response, to pin the parser against the actual wire format
// rather than assumptions about it.
const (
	createRaw = `{"update":{"id":"orders:one","item":"widget","qty":3}}`
	updateRaw = `{"update":{"id":"orders:one","item":"widget","qty":5}}`
	deleteRaw = `{"delete":{"id":"orders:two"}}`
	schemaRaw = `{"define_table":{"changefeed":{"expiry":"1h","original":false},"drop":false,"id":0,"kind":{"kind":"ANY"},"name":"orders","permissions":{"create":false,"delete":false,"select":false,"update":false},"schemafull":false}}`
)

func TestParseRawChange_Upsert(t *testing.T) {
	now := time.Now()
	ev, err := parseRawChange("orders", 42, json.RawMessage(createRaw), now)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ev == nil {
		t.Fatal("expected non-nil event")
	}
	if ev.Op != change.OpUpsert {
		t.Errorf("op = %s, want %s", ev.Op, change.OpUpsert)
	}
	if ev.RecordID != "orders:one" {
		t.Errorf("record id = %s, want orders:one", ev.RecordID)
	}
	var content map[string]interface{}
	if err := json.Unmarshal(ev.Content, &content); err != nil {
		t.Fatalf("content not valid JSON: %v", err)
	}
	if _, hasID := content["id"]; hasID {
		t.Error("content should have id field stripped before MERGE")
	}
	if content["qty"] != float64(3) {
		t.Errorf("contentqty = %v, want 3", content["qty"])
	}
}

func TestParseRawChange_Delete(t *testing.T) {
	ev, err := parseRawChange("orders", 42, json.RawMessage(deleteRaw), time.Now())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ev.Op != change.OpDelete {
		t.Errorf("op = %s, want %s", ev.Op, change.OpDelete)
	}
	if ev.RecordID != "orders:two" {
		t.Errorf("record id = %s, want orders:two", ev.RecordID)
	}
	if ev.Content != nil {
		t.Errorf("delete should carry no content, got %s", ev.Content)
	}
}

func TestParseRawChange_SchemaChangeSkipped(t *testing.T) {
	ev, err := parseRawChange("orders", 42, json.RawMessage(schemaRaw), time.Now())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ev != nil {
		t.Errorf("expected schema change to be skipped (nil event), got %+v", ev)
	}
}

func TestParseRawChange_UpdateCarriesFullContent(t *testing.T) {
	// SurrealDB's change feed represents plain UPDATE the same way as
	// CREATE — a full record snapshot, not a field-level diff — which is
	// what makes MERGE-based apply correct without needing to distinguish
	// create from update at all.
	ev, err := parseRawChange("orders", 43, json.RawMessage(updateRaw), time.Now())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	var content map[string]interface{}
	json.Unmarshal(ev.Content, &content)
	if content["item"] != "widget" || content["qty"] != float64(5) {
		t.Errorf("expected full record content, got %v", content)
	}
}
