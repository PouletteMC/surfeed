// Package surreal is a minimal SurrealDB HTTP client covering exactly what
// surfeed needs: /sql for queries (including SHOW CHANGES and the apply
// path's UPSERT/DELETE), and /export + /import for full-snapshot resync.
//
// It deliberately avoids the official SDK dependency to keep the replica
// binary's footprint small and to control JSON decoding precisely —
// versionstamps must be decoded straight into uint64 fields, never through
// a float64/interface{} intermediate, or values above 2^53 silently lose
// precision.
package surreal

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/PouletteMC/surfeed/internal/config"
	"github.com/PouletteMC/surfeed/internal/versionstamp"
)

// Client talks to one SurrealDB namespace/database over HTTP.
type Client struct {
	baseURL  string
	ns, db   string
	username string
	password string
	http     *http.Client
}

// New builds a Client from a connection config.
func New(conn config.SurrealConn) *Client {
	return &Client{
		baseURL:  strings.TrimSuffix(conn.URL, "/"),
		ns:       conn.Namespace,
		db:       conn.Database,
		username: conn.Username,
		password: conn.Password,
		http:     &http.Client{}, // no Timeout: callers control deadlines via ctx (export/import can be long-running)
	}
}

// StatementResult is one entry of a /sql response array.
type StatementResult struct {
	Time   string          `json:"time"`
	Status string          `json:"status"`
	Result json.RawMessage `json:"result"`
}

// Query executes one or more SurrealQL statements and returns their results
// in order. It returns an error if any statement's status isn't "OK".
func (c *Client) Query(ctx context.Context, ql string) ([]StatementResult, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/sql", strings.NewReader(ql))
	if err != nil {
		return nil, err
	}
	c.setCommonHeaders(req)
	req.Header.Set("Content-Type", "text/plain")

	resp, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("surreal: query request: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("surreal: reading query response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("surreal: query failed (HTTP %d): %s", resp.StatusCode, string(body))
	}

	var results []StatementResult
	if err := json.Unmarshal(body, &results); err != nil {
		return nil, fmt.Errorf("surreal: decoding query response: %w", err)
	}
	for i, r := range results {
		if r.Status != "OK" {
			return results, fmt.Errorf("surreal: statement %d failed: %s", i, string(r.Result))
		}
	}
	return results, nil
}

// ShowChangesEntry is one entry returned by SHOW CHANGES FOR TABLE.
type ShowChangesEntry struct {
	Versionstamp versionstamp.T    `json:"versionstamp"`
	Changes      []json.RawMessage `json:"changes"`
}

// ShowChanges runs SHOW CHANGES FOR TABLE <table> SINCE <since> LIMIT <limit>.
// table must be a trusted, config-supplied identifier — it's interpolated
// directly since SurrealQL has no bind-parameter form for table names in
// this statement.
func (c *Client) ShowChanges(ctx context.Context, table string, since versionstamp.T, limit int) ([]ShowChangesEntry, error) {
	ql := fmt.Sprintf("SHOW CHANGES FOR TABLE %s SINCE %d LIMIT %d;", QuoteIdent(table), uint64(since), limit)
	results, err := c.Query(ctx, ql)
	if err != nil {
		return nil, err
	}
	var entries []ShowChangesEntry
	if err := json.Unmarshal(results[0].Result, &entries); err != nil {
		return nil, fmt.Errorf("surreal: decoding SHOW CHANGES result: %w", err)
	}
	return entries, nil
}

// EnsureChangeFeed idempotently ensures a table has a change feed enabled
// with at least the given retention. Plain `DEFINE TABLE` errors if the
// table already exists (SurrealDB 3.x requires an explicit OVERWRITE to
// redefine), so this uses IF NOT EXISTS — a no-op on repeat calls rather
// than clobbering an existing definition.
func (c *Client) EnsureChangeFeed(ctx context.Context, table string, retention string) error {
	ql := fmt.Sprintf("DEFINE TABLE IF NOT EXISTS %s CHANGEFEED %s;", QuoteIdent(table), retention)
	_, err := c.Query(ctx, ql)
	return err
}

// EnsureTable idempotently defines a plain schemaless table with no change
// feed. SurrealDB errors on SELECT/UPSERT-target-scan against a table that
// was never DEFINE'd at all (unlike an empty-but-defined table, which
// behaves normally), so callers that query a table before writing to it —
// e.g. reading back a watermark row on first-ever startup — need this run
// first.
func (c *Client) EnsureTable(ctx context.Context, table string) error {
	ql := fmt.Sprintf("DEFINE TABLE IF NOT EXISTS %s;", QuoteIdent(table))
	_, err := c.Query(ctx, ql)
	return err
}

// EnsureNamespaceDatabase idempotently defines this client's namespace and
// database. SurrealDB doesn't auto-create either on first use over HTTP —
// every other statement 404s until this has run at least once.
func (c *Client) EnsureNamespaceDatabase(ctx context.Context) error {
	ql := fmt.Sprintf("DEFINE NAMESPACE IF NOT EXISTS %s; DEFINE DATABASE IF NOT EXISTS %s;", QuoteIdent(c.ns), QuoteIdent(c.db))
	_, err := c.Query(ctx, ql)
	return err
}

// Export streams a full database snapshot to w (GET /export — POST /export
// requires a body SurrealDB doesn't otherwise want, so GET is the form
// that actually works over HTTP).
func (c *Client) Export(ctx context.Context, w io.Writer) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/export", nil)
	if err != nil {
		return err
	}
	c.setCommonHeaders(req)

	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("surreal: export request: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("surreal: export failed (HTTP %d): %s", resp.StatusCode, string(body))
	}
	if _, err := io.Copy(w, resp.Body); err != nil {
		return fmt.Errorf("surreal: streaming export: %w", err)
	}
	return nil
}

// Import replays a SurrealQL export (as produced by Export) from r (POST
// /import). Unlike /sql, a per-statement failure (e.g. the target
// namespace/database doesn't exist) still returns HTTP 200 — the actual
// outcome is only visible in the response body, which is empty on success
// and a per-statement error array on failure. So the body must always be
// parsed and checked, not just the status code.
func (c *Client) Import(ctx context.Context, r io.Reader) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/import", r)
	if err != nil {
		return err
	}
	c.setCommonHeaders(req)
	req.Header.Set("Content-Type", "text/plain")

	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("surreal: import request: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("surreal: reading import response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("surreal: import failed (HTTP %d): %s", resp.StatusCode, string(body))
	}

	var results []StatementResult
	if len(body) > 0 {
		if err := json.Unmarshal(body, &results); err != nil {
			return fmt.Errorf("surreal: decoding import response: %w", err)
		}
	}
	for i, r := range results {
		if r.Status != "OK" {
			return fmt.Errorf("surreal: import statement %d failed: %s", i, string(r.Result))
		}
	}
	return nil
}

func (c *Client) setCommonHeaders(req *http.Request) {
	req.SetBasicAuth(c.username, c.password)
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Surreal-NS", c.ns)
	req.Header.Set("Surreal-DB", c.db)
}

// QuoteIdent backtick-quotes a SurrealQL identifier so table names with
// unusual characters can't break out of the statement. Config-supplied
// table names are trusted, but this keeps generated SQL well-formed
// regardless.
func QuoteIdent(ident string) string {
	if ident == "" {
		return "``"
	}
	return "`" + strings.ReplaceAll(ident, "`", "\\`") + "`"
}
