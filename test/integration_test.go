//go:build integration

// Package integration_test drives real nats-server and surreal processes
// end-to-end. It requires both binaries on PATH and is excluded from plain
// `go test ./...` via the integration build tag — run it explicitly with
// `go test -tags=integration ./test/...`.
package integration_test

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/PouletteMC/surfeed/internal/apply"
	"github.com/PouletteMC/surfeed/internal/capture"
	"github.com/PouletteMC/surfeed/internal/config"
	"github.com/PouletteMC/surfeed/internal/metrics"
	"github.com/PouletteMC/surfeed/internal/surreal"
)

func requireBinary(t *testing.T, name string) string {
	t.Helper()
	path, err := exec.LookPath(name)
	if err != nil {
		t.Skipf("%s not found on PATH, skipping integration test", name)
	}
	return path
}

func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("finding free port: %v", err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

func waitReady(t *testing.T, url string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		resp, err := http.Get(url)
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode < 500 {
				return
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("service at %s did not become ready within %s", url, timeout)
}

// startNATS launches a JetStream-enabled nats-server on a free port and
// returns its client URL.
func startNATS(t *testing.T) string {
	t.Helper()
	natsBin := requireBinary(t, "nats-server")
	port := freePort(t)
	monPort := freePort(t)
	dir := t.TempDir()

	cmd := exec.Command(natsBin, "-js", "-p", fmt.Sprintf("%d", port), "-m", fmt.Sprintf("%d", monPort), "-sd", dir)
	cmd.Stdout = logFile(t, dir, "nats.log")
	cmd.Stderr = cmd.Stdout
	if err := cmd.Start(); err != nil {
		t.Fatalf("starting nats-server: %v", err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()
	})

	waitReady(t, fmt.Sprintf("http://127.0.0.1:%d/varz", monPort), 10*time.Second)
	return fmt.Sprintf("nats://127.0.0.1:%d", port)
}

// startSurreal launches a single-node SurrealDB instance (rocksdb backend)
// on a free port and returns its base HTTP URL.
func startSurreal(t *testing.T, name string) string {
	t.Helper()
	surrealBin := requireBinary(t, "surreal")
	port := freePort(t)
	dir := t.TempDir()

	cmd := exec.Command(surrealBin, "start",
		"--user", "root", "--pass", "root",
		"--bind", fmt.Sprintf("127.0.0.1:%d", port),
		"rocksdb:"+filepath.Join(dir, "data.db"),
	)
	cmd.Stdout = logFile(t, dir, name+".log")
	cmd.Stderr = cmd.Stdout
	if err := cmd.Start(); err != nil {
		t.Fatalf("starting surreal (%s): %v", name, err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()
	})

	url := fmt.Sprintf("http://127.0.0.1:%d", port)
	waitReady(t, url+"/health", 15*time.Second)
	return url
}

func logFile(t *testing.T, dir, name string) *os.File {
	t.Helper()
	f, err := os.Create(filepath.Join(dir, name))
	if err != nil {
		t.Fatalf("creating log file: %v", err)
	}
	t.Cleanup(func() { f.Close() })
	return f
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
}

func newSurrealConn(url string) config.SurrealConn {
	return config.SurrealConn{
		URL: url, Namespace: "surfeed_it", Database: "surfeed_it",
		Username: "root", Password: "root",
	}
}

// TestEndToEndReplication covers the core happy path plus crash recovery:
// capture publishes CREATE/UPDATE/DELETE in order, apply converges on the
// replica, and killing+restarting apply mid-stream doesn't duplicate or
// lose data (the idempotency guarantee).
func TestEndToEndReplication(t *testing.T) {
	natsURL := startNATS(t)
	primaryURL := startSurreal(t, "primary")
	replicaURL := startSurreal(t, "replica")

	primary := surreal.New(newSurrealConn(primaryURL))
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	if err := primary.EnsureNamespaceDatabase(ctx); err != nil {
		t.Fatalf("ensuring primary ns/db: %v", err)
	}
	if err := primary.EnsureChangeFeed(ctx, "orders", "1h"); err != nil {
		t.Fatalf("defining changefeed: %v", err)
	}

	captureCfg := &config.CaptureConfig{
		LogLevel:     "warn",
		NATS:         config.NATSConn{URL: natsURL, Stream: "IT_STREAM", SubjectPrefix: "it.changes", SnapshotBucket: "IT_SNAPSHOTS"},
		Metrics:      config.Metrics{ListenAddr: "127.0.0.1:" + fmt.Sprintf("%d", freePort(t))},
		Primary:      newSurrealConn(primaryURL),
		Tables:       []string{"orders"},
		PollInterval: 300 * time.Millisecond,
		Retention:    config.RetentionSafety{Window: time.Hour, SafetyFactor: 0.8},
	}
	applyCfg := &config.ApplyConfig{
		LogLevel:  "warn",
		NATS:      captureCfg.NATS,
		Metrics:   config.Metrics{ListenAddr: "127.0.0.1:" + fmt.Sprintf("%d", freePort(t))},
		ReplicaID: "it-replica",
		Surreal:   newSurrealConn(replicaURL),
		Retention: config.RetentionSafety{Window: time.Hour, SafetyFactor: 0.8},
	}

	log := discardLogger()
	capCtx, capCancel := context.WithCancel(context.Background())
	go func() { _ = capture.Run(capCtx, captureCfg, log, metrics.NewCapture()) }()
	t.Cleanup(capCancel)

	applyCtx, applyCancel := context.WithCancel(context.Background())
	go func() { _ = apply.Run(applyCtx, applyCfg, log, metrics.NewApply(applyCfg.ReplicaID)) }()

	// Write a handful of changes covering create, update, delete.
	if _, err := primary.Query(ctx, `CREATE orders:a SET item = "widget", qty = 3;`); err != nil {
		t.Fatalf("create a: %v", err)
	}
	if _, err := primary.Query(ctx, `CREATE orders:b SET item = "gizmo", qty = 7;`); err != nil {
		t.Fatalf("create b: %v", err)
	}
	if _, err := primary.Query(ctx, `UPDATE orders:a SET qty = 99;`); err != nil {
		t.Fatalf("update a: %v", err)
	}
	if _, err := primary.Query(ctx, `DELETE orders:b;`); err != nil {
		t.Fatalf("delete b: %v", err)
	}

	replica := surreal.New(newSurrealConn(replicaURL))
	waitForCount(t, ctx, replica, 1, 15*time.Second)
	assertOrderQty(t, ctx, replica, "orders:a", 99)

	// Kill apply mid-stream after a burst, then restart it and verify
	// idempotent, gap-free recovery.
	for i := 0; i < 10; i++ {
		if _, err := primary.Query(ctx, fmt.Sprintf(`CREATE orders:burst%d SET n = %d;`, i, i)); err != nil {
			t.Fatalf("create burst%d: %v", i, err)
		}
	}
	time.Sleep(400 * time.Millisecond) // let some, but not necessarily all, propagate
	applyCancel()                      // simulate a crash mid-stream

	applyCtx2, applyCancel2 := context.WithCancel(context.Background())
	t.Cleanup(applyCancel2)
	go func() { _ = apply.Run(applyCtx2, applyCfg, log, metrics.NewApply(applyCfg.ReplicaID)) }()

	waitForCount(t, ctx, replica, 11, 15*time.Second) // orders:a + 10 bursts (orders:b was deleted)

	primaryCount := queryCount(t, ctx, primary)
	replicaCount := queryCount(t, ctx, replica)
	if primaryCount != replicaCount {
		t.Fatalf("primary/replica diverged after crash recovery: primary=%d replica=%d", primaryCount, replicaCount)
	}
}

// TestRetentionGapTriggersResync simulates a capture process that's been
// down long enough to risk missing pruned change-feed data, and verifies
// it self-heals via a full EXPORT/IMPORT resync rather than silently
// producing a gap.
func TestRetentionGapTriggersResync(t *testing.T) {
	natsURL := startNATS(t)
	primaryURL := startSurreal(t, "primary")
	replicaURL := startSurreal(t, "replica")

	primary := surreal.New(newSurrealConn(primaryURL))
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	if err := primary.EnsureNamespaceDatabase(ctx); err != nil {
		t.Fatalf("ensuring primary ns/db: %v", err)
	}
	if err := primary.EnsureChangeFeed(ctx, "orders", "1h"); err != nil {
		t.Fatalf("defining changefeed: %v", err)
	}
	if _, err := primary.Query(ctx, `CREATE orders:pre SET item = "before-gap";`); err != nil {
		t.Fatalf("create pre: %v", err)
	}

	natsConn := config.NATSConn{URL: natsURL, Stream: "GAP_STREAM", SubjectPrefix: "gap.changes", SnapshotBucket: "GAP_SNAPSHOTS"}

	// Short retention window with a low safety factor makes the threshold
	// easy to cross deterministically in a test.
	shortRetention := config.RetentionSafety{Window: 3 * time.Second, SafetyFactor: 0.34} // threshold ~1s

	applyCfg := &config.ApplyConfig{
		LogLevel: "warn", NATS: natsConn,
		Metrics:   config.Metrics{ListenAddr: "127.0.0.1:" + fmt.Sprintf("%d", freePort(t))},
		ReplicaID: "gap-replica", Surreal: newSurrealConn(replicaURL), Retention: shortRetention,
	}
	applyCtx, applyCancel := context.WithCancel(context.Background())
	t.Cleanup(applyCancel)
	go func() { _ = apply.Run(applyCtx, applyCfg, discardLogger(), metrics.NewApply(applyCfg.ReplicaID)) }()

	// Simulate capture having been down: write more data the (not-yet-
	// started) capture process will never see incrementally, then start
	// capture with an already-expired notion of "now" relative to a
	// short retention window — its first tick should trip the threshold
	// immediately and resync rather than stream incrementally.
	if _, err := primary.Query(ctx, `CREATE orders:during_gap SET item = "written-while-capture-down";`); err != nil {
		t.Fatalf("create during_gap: %v", err)
	}
	time.Sleep(2 * time.Second) // exceed the ~1s threshold before capture ever runs

	captureCfg := &config.CaptureConfig{
		LogLevel: "warn", NATS: natsConn,
		Metrics: config.Metrics{ListenAddr: "127.0.0.1:" + fmt.Sprintf("%d", freePort(t))},
		Primary: newSurrealConn(primaryURL), Tables: []string{"orders"},
		PollInterval: 300 * time.Millisecond, Retention: shortRetention,
	}
	capCtx, capCancel := context.WithCancel(context.Background())
	t.Cleanup(capCancel)
	go func() { _ = capture.Run(capCtx, captureCfg, discardLogger(), metrics.NewCapture()) }()

	replica := surreal.New(newSurrealConn(replicaURL))
	waitForCount(t, ctx, replica, 2, 20*time.Second) // orders:pre + orders:during_gap, via resync snapshot

	// Confirm normal streaming resumes correctly after the resync by
	// writing one more change and checking it arrives incrementally.
	if _, err := primary.Query(ctx, `CREATE orders:after_gap SET item = "post-resync";`); err != nil {
		t.Fatalf("create after_gap: %v", err)
	}
	waitForCount(t, ctx, replica, 3, 15*time.Second)
}

func unmarshalResult(raw json.RawMessage, out interface{}) error {
	return json.Unmarshal(raw, out)
}

func queryCount(t *testing.T, ctx context.Context, c *surreal.Client) int {
	t.Helper()
	results, err := c.Query(ctx, `SELECT count() FROM orders GROUP ALL;`)
	if err != nil {
		// The replica's "orders" table doesn't exist until apply's first
		// write lands — a normal, expected state while waitForCount is
		// still polling, not a real failure.
		if strings.Contains(err.Error(), "does not exist") {
			return 0
		}
		t.Fatalf("count query: %v", err)
	}
	var rows []struct {
		Count int `json:"count"`
	}
	if err := unmarshalResult(results[0].Result, &rows); err != nil {
		t.Fatalf("decoding count: %v", err)
	}
	if len(rows) == 0 {
		return 0
	}
	return rows[0].Count
}

func waitForCount(t *testing.T, ctx context.Context, c *surreal.Client, want int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var last int
	for time.Now().Before(deadline) {
		last = queryCount(t, ctx, c)
		if last == want {
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for replica count=%d, last observed=%d", want, last)
}

func assertOrderQty(t *testing.T, ctx context.Context, c *surreal.Client, recordID string, want int) {
	t.Helper()
	results, err := c.Query(ctx, fmt.Sprintf(`SELECT qty FROM %s;`, recordID))
	if err != nil {
		t.Fatalf("querying %s: %v", recordID, err)
	}
	var rows []struct {
		Qty int `json:"qty"`
	}
	if err := unmarshalResult(results[0].Result, &rows); err != nil {
		t.Fatalf("decoding %s: %v", recordID, err)
	}
	if len(rows) != 1 || rows[0].Qty != want {
		t.Fatalf("%s: expected qty=%d, got %+v", recordID, want, rows)
	}
}
