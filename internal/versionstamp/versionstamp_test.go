package versionstamp

import (
	"encoding/json"
	"testing"
)

// Regression test for the precision concern documented on type T: a real
// SurrealDB versionstamp observed in testing exceeds 2^53 and would
// silently round through a float64 decode path.
func TestLargeVersionstampSurvivesJSONRoundtrip(t *testing.T) {
	const raw = `117113582602878976` // > 2^53 (9007199254740992)

	type wrapper struct {
		VS T `json:"vs"`
	}
	var w wrapper
	if err := json.Unmarshal([]byte(`{"vs":`+raw+`}`), &w); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if got, want := uint64(w.VS), uint64(117113582602878976); got != want {
		t.Fatalf("versionstamp lost precision: got %d, want %d", got, want)
	}
}

func TestLess(t *testing.T) {
	if !T(1).Less(T(2)) {
		t.Error("1 should be less than 2")
	}
	if T(2).Less(T(1)) {
		t.Error("2 should not be less than 1")
	}
}

func TestMax(t *testing.T) {
	if Max(T(5), T(9)) != T(9) {
		t.Error("Max(5, 9) should be 9")
	}
	if Max(T(9), T(5)) != T(9) {
		t.Error("Max(9, 5) should be 9")
	}
}
