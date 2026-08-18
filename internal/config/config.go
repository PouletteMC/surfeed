// Package config loads surfeed's YAML configuration, with environment
// variable overrides for values operators commonly want to keep out of
// files on disk (credentials, connection URLs).
package config

import (
	"fmt"
	"os"
	"time"

	"gopkg.in/yaml.v3"
)

// SurrealConn describes how to reach a SurrealDB instance over HTTP.
type SurrealConn struct {
	URL       string `yaml:"url"`
	Namespace string `yaml:"namespace"`
	Database  string `yaml:"database"`
	Username  string `yaml:"username"`
	Password  string `yaml:"password"`
}

// NATSConn describes the NATS JetStream connection shared by capture and apply.
type NATSConn struct {
	URL            string `yaml:"url"`
	Stream         string `yaml:"stream"`
	SubjectPrefix  string `yaml:"subject_prefix"`
	SnapshotBucket string `yaml:"snapshot_bucket"`
	CredsFile      string `yaml:"creds_file"`
	TLSCACert      string `yaml:"tls_ca_cert"`
	TLSCert        string `yaml:"tls_cert"`
	TLSKey         string `yaml:"tls_key"`
}

// RetentionSafety configures gap detection against the SurrealDB change
// feed's retention window.
type RetentionSafety struct {
	// Window must match (or be <= ) the CHANGEFEED duration configured on
	// the source tables, e.g. "72h" for `CHANGEFEED 3d`.
	Window time.Duration `yaml:"window"`
	// SafetyFactor (0,1) — a resync triggers once watermark age exceeds
	// Window * SafetyFactor, leaving margin before the feed prunes data
	// surfeed hasn't captured yet.
	SafetyFactor float64 `yaml:"safety_factor"`
}

// Metrics configures the Prometheus HTTP exporter.
type Metrics struct {
	ListenAddr string `yaml:"listen_addr"`
}

// CaptureConfig is the top-level config for `surfeed capture`.
type CaptureConfig struct {
	LogLevel     string          `yaml:"log_level"`
	NATS         NATSConn        `yaml:"nats"`
	Metrics      Metrics         `yaml:"metrics"`
	Primary      SurrealConn     `yaml:"primary"`
	Tables       []string        `yaml:"tables"`
	PollInterval time.Duration   `yaml:"poll_interval"`
	Retention    RetentionSafety `yaml:"retention"`
}

// ApplyConfig is the top-level config for `surfeed apply`.
type ApplyConfig struct {
	LogLevel  string          `yaml:"log_level"`
	NATS      NATSConn        `yaml:"nats"`
	Metrics   Metrics         `yaml:"metrics"`
	ReplicaID string          `yaml:"replica_id"`
	Surreal   SurrealConn     `yaml:"surreal"`
	Retention RetentionSafety `yaml:"retention"`
}

func applyDefaults(nats *NATSConn, metrics *Metrics, level *string, poll *time.Duration, ret *RetentionSafety) {
	if nats.Stream == "" {
		nats.Stream = "SURFEED_CHANGES"
	}
	if nats.SubjectPrefix == "" {
		nats.SubjectPrefix = "surfeed.changes"
	}
	if nats.SnapshotBucket == "" {
		nats.SnapshotBucket = nats.Stream + "_SNAPSHOTS"
	}
	if metrics.ListenAddr == "" {
		metrics.ListenAddr = "127.0.0.1:9640"
	}
	if *level == "" {
		*level = "info"
	}
	if poll != nil && *poll == 0 {
		*poll = 2 * time.Second
	}
	if ret.SafetyFactor == 0 {
		ret.SafetyFactor = 0.8
	}
	if ret.Window == 0 {
		ret.Window = 72 * time.Hour
	}
}

// LoadCapture reads and validates a capture config file, applying
// SURFEED_CAPTURE_* env overrides for credentials.
func LoadCapture(path string) (*CaptureConfig, error) {
	var cfg CaptureConfig
	if err := readYAML(path, &cfg); err != nil {
		return nil, err
	}
	overrideString(&cfg.Primary.URL, "SURFEED_CAPTURE_PRIMARY_URL")
	overrideString(&cfg.Primary.Username, "SURFEED_CAPTURE_PRIMARY_USERNAME")
	overrideString(&cfg.Primary.Password, "SURFEED_CAPTURE_PRIMARY_PASSWORD")
	overrideString(&cfg.NATS.URL, "SURFEED_NATS_URL")
	overrideString(&cfg.NATS.CredsFile, "SURFEED_NATS_CREDS_FILE")
	applyDefaults(&cfg.NATS, &cfg.Metrics, &cfg.LogLevel, &cfg.PollInterval, &cfg.Retention)

	if cfg.Primary.URL == "" {
		return nil, fmt.Errorf("config: primary.url is required")
	}
	if cfg.Primary.Namespace == "" || cfg.Primary.Database == "" {
		return nil, fmt.Errorf("config: primary.namespace and primary.database are required")
	}
	if len(cfg.Tables) == 0 {
		return nil, fmt.Errorf("config: at least one table is required")
	}
	if cfg.NATS.URL == "" {
		return nil, fmt.Errorf("config: nats.url is required")
	}
	return &cfg, nil
}

// LoadApply reads and validates an apply config file, applying
// SURFEED_APPLY_* env overrides for credentials.
func LoadApply(path string) (*ApplyConfig, error) {
	var cfg ApplyConfig
	if err := readYAML(path, &cfg); err != nil {
		return nil, err
	}
	overrideString(&cfg.Surreal.URL, "SURFEED_APPLY_SURREAL_URL")
	overrideString(&cfg.Surreal.Username, "SURFEED_APPLY_SURREAL_USERNAME")
	overrideString(&cfg.Surreal.Password, "SURFEED_APPLY_SURREAL_PASSWORD")
	overrideString(&cfg.NATS.URL, "SURFEED_NATS_URL")
	overrideString(&cfg.NATS.CredsFile, "SURFEED_NATS_CREDS_FILE")
	overrideString(&cfg.ReplicaID, "SURFEED_APPLY_REPLICA_ID")
	applyDefaults(&cfg.NATS, &cfg.Metrics, &cfg.LogLevel, nil, &cfg.Retention)

	if cfg.ReplicaID == "" {
		return nil, fmt.Errorf("config: apply.replica_id is required")
	}
	if cfg.Surreal.URL == "" {
		return nil, fmt.Errorf("config: surreal.url is required")
	}
	if cfg.Surreal.Namespace == "" || cfg.Surreal.Database == "" {
		return nil, fmt.Errorf("config: surreal.namespace and surreal.database are required")
	}
	if cfg.NATS.URL == "" {
		return nil, fmt.Errorf("config: nats.url is required")
	}
	return &cfg, nil
}

func readYAML(path string, out interface{}) error {
	b, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("config: reading %s: %w", path, err)
	}
	if err := yaml.Unmarshal(b, out); err != nil {
		return fmt.Errorf("config: parsing %s: %w", path, err)
	}
	return nil
}

func overrideString(dst *string, envVar string) {
	if v := os.Getenv(envVar); v != "" {
		*dst = v
	}
}
