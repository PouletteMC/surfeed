package config

import (
	"os"
	"path/filepath"
	"testing"
)

func writeTempYAML(t *testing.T, content string) string {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("writing temp config: %v", err)
	}
	return path
}

func TestLoadCapture_Defaults(t *testing.T) {
	path := writeTempYAML(t, `
nats:
  url: "nats://example.invalid:4222"
primary:
  url: "http://primary.example.invalid:8000"
  namespace: "ns"
  database: "db"
tables:
  - "orders"
`)
	cfg, err := LoadCapture(path)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.NATS.Stream != "SURFEED_CHANGES" {
		t.Errorf("default stream = %s", cfg.NATS.Stream)
	}
	if cfg.NATS.SubjectPrefix != "surfeed.changes" {
		t.Errorf("default subject prefix = %s", cfg.NATS.SubjectPrefix)
	}
	if cfg.NATS.SnapshotBucket != "SURFEED_CHANGES_SNAPSHOTS" {
		t.Errorf("default snapshot bucket = %s", cfg.NATS.SnapshotBucket)
	}
	if cfg.PollInterval.String() != "2s" {
		t.Errorf("default poll interval = %s", cfg.PollInterval)
	}
	if cfg.Retention.SafetyFactor != 0.8 {
		t.Errorf("default safety factor = %v", cfg.Retention.SafetyFactor)
	}
}

func TestLoadCapture_MissingRequiredFields(t *testing.T) {
	path := writeTempYAML(t, `
nats:
  url: "nats://example.invalid:4222"
`)
	if _, err := LoadCapture(path); err == nil {
		t.Fatal("expected error for missing primary.url and tables")
	}
}

func TestLoadCapture_EnvOverride(t *testing.T) {
	path := writeTempYAML(t, `
nats:
  url: "nats://example.invalid:4222"
primary:
  url: "http://primary.example.invalid:8000"
  namespace: "ns"
  database: "db"
  password: "from-file"
tables:
  - "orders"
`)
	t.Setenv("SURFEED_CAPTURE_PRIMARY_PASSWORD", "from-env")
	cfg, err := LoadCapture(path)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.Primary.Password != "from-env" {
		t.Errorf("password = %s, want env override", cfg.Primary.Password)
	}
}

func TestLoadApply_MissingReplicaID(t *testing.T) {
	path := writeTempYAML(t, `
nats:
  url: "nats://example.invalid:4222"
surreal:
  url: "http://replica.example.invalid:8000"
  namespace: "ns"
  database: "db"
`)
	if _, err := LoadApply(path); err == nil {
		t.Fatal("expected error for missing replica_id")
	}
}
