package surreal

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/PouletteMC/surfeed/internal/config"
)

func testClient(t *testing.T, handler http.HandlerFunc) *Client {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	return New(config.SurrealConn{URL: srv.URL, Namespace: "ns", Database: "db", Username: "root", Password: "root"})
}

func TestQuery_StatementError(t *testing.T) {
	c := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`[{"status":"ERR","result":"boom","time":"1ms"}]`))
	})
	_, err := c.Query(context.Background(), "SELECT 1;")
	if err == nil {
		t.Fatal("expected error for non-OK statement status")
	}
}

func TestQuery_Success(t *testing.T) {
	c := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`[{"status":"OK","result":[{"n":1}],"time":"1ms"}]`))
	})
	results, err := c.Query(context.Background(), "SELECT 1;")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(results) != 1 || results[0].Status != "OK" {
		t.Fatalf("unexpected results: %+v", results)
	}
}

func TestShowChanges_DecodesLargeVersionstamp(t *testing.T) {
	c := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`[{"status":"OK","time":"1ms","result":[{"versionstamp":117113582602878976,"changes":[{"update":{"id":"orders:one"}}]}]}]`))
	})
	entries, err := c.ShowChanges(context.Background(), "orders", 0, 100)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("expected 1 entry, got %d", len(entries))
	}
	if uint64(entries[0].Versionstamp) != 117113582602878976 {
		t.Errorf("versionstamp = %d, want 117113582602878976", uint64(entries[0].Versionstamp))
	}
}

// Import's /import endpoint returns HTTP 200 even when statements fail —
// the failure only shows up in the response body. This is a regression
// test for that exact behavior, discovered against a real SurrealDB 3.1.4
// instance during development.
func TestImport_DetectsPerStatementErrorDespiteHTTP200(t *testing.T) {
	c := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`[{"status":"ERR","result":"The database 'db' does not exist","time":"1ms"}]`))
	})
	err := c.Import(context.Background(), strings.NewReader("DEFINE TABLE x;"))
	if err == nil {
		t.Fatal("expected error despite HTTP 200, since the body reports a statement failure")
	}
}

func TestImport_SuccessIsEmptyArray(t *testing.T) {
	c := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`[]`))
	})
	if err := c.Import(context.Background(), strings.NewReader("DEFINE TABLE x;")); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestExport_UsesGET(t *testing.T) {
	c := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Errorf("expected GET, got %s", r.Method)
		}
		w.Write([]byte("-- export content"))
	})
	var buf bytes.Buffer
	if err := c.Export(context.Background(), &buf); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if buf.String() != "-- export content" {
		t.Errorf("unexpected export content: %s", buf.String())
	}
}

func TestQuoteIdent(t *testing.T) {
	if QuoteIdent("orders") != "`orders`" {
		t.Errorf("got %s", QuoteIdent("orders"))
	}
	if QuoteIdent("weird`name") != "`weird\\`name`" {
		t.Errorf("got %s", QuoteIdent("weird`name"))
	}
}
