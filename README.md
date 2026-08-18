# surfeed

Durable, async, single-writer replication for [SurrealDB](https://surrealdb.com),
using [NATS JetStream](https://docs.nats.io/nats-concepts/jetstream) as the
transport. One primary is the only writer; replicas exist purely for
disaster recovery — there's no read routing, no multi-writer support, and
no consensus-based clustering.

```
primary (writer)                                    replica (DR only)
┌───────────────┐   1. poll SHOW CHANGES   ┌────┐   3. consume, apply    ┌───────────────┐
│ SurrealDB      │◄────── every 1-2s ───────┤    │◄── in versionstamp ───┤ SurrealDB      │
│ (CHANGEFEED on │                          │NATS│      order            │ (single-node,  │
│  replicated     │  2. publish, ordered    │Jet-│                        │  RocksDB/      │
│  tables)        ├──── by versionstamp ────►Stream                       │  SurrealKV)    │
│                 │                          │    │                       │                │
│ surfeed capture │                          └────┘                       │ surfeed apply  │
└───────────────┘                                                        └───────────────┘
```

capture never touches the primary's write path — it's a separate polling
loop, so it can't add latency to an application write.

## Correctness guarantees

- **Idempotent apply.** Every CREATE/UPDATE becomes `UPSERT ... MERGE`
  keyed on the record's own ID; every DELETE is a plain `DELETE` by ID.
  Redelivering the same message twice — after a crash, a NAK'd retry, or
  stream-level dedup overlap — is always a safe no-op.
- **Global versionstamp ordering, no partitioning.** SurrealDB
  versionstamps are monotonic across every table in a database, not just
  within one table. capture merges `SHOW CHANGES` output from all
  configured tables into a single globally ordered publish sequence, and
  apply consumes with exactly one message in flight at a time
  (`MaxAckPending: 1`) so it never reorders across a redelivery.
- **Retention-gap detection, not silent gaps.** capture tracks how long
  it's been since it last confirmed it's caught up with each table's
  change feed. If that age would exceed the feed's retention window
  (configurable, with a safety margin), it triggers a full EXPORT/IMPORT
  resync automatically rather than risk `SHOW CHANGES SINCE` silently
  skipping data the feed has already pruned. The same mechanism bootstraps
  a brand-new replica.

## Quickstart (single machine, no leaf nodes)

```bash
# 1. Two local SurrealDB instances and one NATS server with JetStream.
nats-server -js &
surreal start --user root --pass root --bind 127.0.0.1:8000 rocksdb:./primary.db &
surreal start --user root --pass root --bind 127.0.0.1:8001 rocksdb:./replica.db &

# 2. Define your namespace/database/tables + change feeds on the primary.
curl -u root:root -H 'Surreal-NS: myapp' -H 'Surreal-DB: myapp' \
  -X POST http://127.0.0.1:8000/sql -d '
    DEFINE NAMESPACE myapp; DEFINE DATABASE myapp;
    DEFINE TABLE orders CHANGEFEED 72h;'

# 3. Build and run capture + apply.
go build -o surfeed ./cmd/surfeed
cp configs/capture.example.yaml capture.yaml   # point at 127.0.0.1:8000
cp configs/apply.example.yaml   apply.yaml     # point at 127.0.0.1:8001
./surfeed capture -config capture.yaml &
./surfeed apply   -config apply.yaml &
```

Write to the primary; watch it show up on the replica within a poll
interval or two.

For a real deployment with a resource-constrained replica dialing out over
the internet, see [deploy/nats](deploy/nats) for the leaf-node topology and
[deploy/systemd](deploy/systemd) for example service units.

## Configuration

Full field reference: [configs/capture.example.yaml](configs/capture.example.yaml)
and [configs/apply.example.yaml](configs/apply.example.yaml). Every value
is settable from the YAML file; the ones you'd most want to keep out of a
config file on disk can also come from environment variables:

| Env var | Overrides |
|---|---|
| `SURFEED_NATS_URL` | `nats.url` (both capture and apply) |
| `SURFEED_NATS_CREDS_FILE` | `nats.creds_file` (both) |
| `SURFEED_CAPTURE_PRIMARY_URL` / `_USERNAME` / `_PASSWORD` | `primary.*` |
| `SURFEED_APPLY_SURREAL_URL` / `_USERNAME` / `_PASSWORD` | `surreal.*` |
| `SURFEED_APPLY_REPLICA_ID` | `replica_id` |

## Adding a new replica

1. Give it a unique `replica_id` in its `apply.yaml` — this becomes its
   JetStream durable consumer name. Reusing an existing ID would split one
   replica's stream of changes across two processes instead of giving each
   replica everything.
2. Stand up its NATS leaf node (see [deploy/nats](deploy/nats)) and local
   SurrealDB instance.
3. Start `surfeed apply`. A replica with no prior watermark starts with
   `skip_below = 0`, so it will apply the entire retained backlog on the
   stream — for a large primary, this is usually slower than a real
   bootstrap. To bootstrap instead, either:
   - Let it run — for a light workload, replaying the full stream backlog
     from `SINCE 0` is often fine.
   - Force a resync immediately by running a short-retention `capture`
     restart against a throwaway/local config, which trips the retention
     check on its very next poll (see "How a resync is triggered" below)
     — or drive `internal/resync.Trigger.Run` directly for a one-off
     bootstrap without needing to fake a retention breach.

## How a resync is triggered and verified

capture checks, every poll interval, whether `time.Since(lastCapture)` for
any table exceeds `retention.window * retention.safety_factor`. If so it:

1. Writes a marker record and reads back its own change-feed versionstamp
   — this is what pins down a safe "everything at or before this
   versionstamp is in the export" boundary, even though the marker write
   and the EXPORT that follows aren't one atomic operation.
2. Runs `EXPORT` against the primary and stores the snapshot in a
   JetStream Object Store.
3. Publishes a control message (interleaved in-order with regular change
   events) pointing replicas at the snapshot and marker versionstamp.
4. Resets its own cursor to the marker and resumes normal polling.

Each replica's apply process, on seeing that control message, wipes its
local database, imports the snapshot, and starts skipping any change
event at or below the marker versionstamp (already covered by the
snapshot) before resuming normal incremental apply.

**Verifying it happened:** grep replica and capture logs for
`CRITICAL: applying full resync snapshot` / `CRITICAL: capture watermark
age exceeds retention safety threshold` — both are logged at `WARN` and
deliberately impossible to miss. `surfeed_capture_resync_total` and
`surfeed_apply_resync_total` (Prometheus) count them over time.

## Metrics

Both subcommands expose Prometheus text format on `metrics.listen_addr`
(`/metrics`). Notable series:

- `surfeed_capture_watermark_age_seconds{table}` — how long since capture
  last confirmed it's caught up with that table's change feed; the basis
  for retention-gap detection.
- `surfeed_apply_lag_seconds{replica}` — age of the last change this
  replica actually applied.
- `surfeed_apply_queue_depth{replica}` — pending (unacked) messages on the
  replica's durable consumer.
- `surfeed_capture_resync_total`, `surfeed_apply_resync_total` — full
  EXPORT/IMPORT resyncs triggered/applied.

## Known limitations

- **JSON type fidelity.** capture reads changes via SurrealDB's HTTP `/sql`
  endpoint and republishes the JSON it gets back; apply writes it back via
  another JSON-carrying SurrealQL statement. JSON has no native
  `datetime`/`decimal`/record-link types, so a field that was a SurrealQL
  datetime on the primary round-trips as a plain string on the replica
  unless SurrealDB's own type coercion on write happens to reconstruct it.
  Plain strings, numbers, booleans, objects, and arrays are unaffected.
  Fixing this fully would mean moving to the binary WebSocket/RPC protocol
  (CBOR-encoded, type-preserving) instead of HTTP/JSON — a larger change
  than this project's dependency budget currently allows.
- **Resync snapshot fetches need a live hub link.** Regular change events
  buffer durably in a replica's mirrored JetStream stream during an
  outage. The resync snapshot itself is fetched from the hub's Object
  Store on demand, so applying one requires connectivity at that moment
  — see [deploy/nats](deploy/nats#a-known-simplification-resync-snapshots-need-a-live-hub-link)
  for the tradeoff and how to close it if you need to.
- **Schema changes aren't replicated incrementally.** capture only turns
  `update`/`delete` change-feed entries into events; `DEFINE TABLE`/
  `DEFINE FIELD` entries are intentionally skipped. Schema reaches
  replicas only via a full resync's EXPORT/IMPORT. If you evolve your
  schema (e.g. add a field), a new replica bootstrapped afterward gets it
  automatically; existing replicas don't need to (`UPSERT ... MERGE`
  handles field addition/removal for data), but if you need a schema-only
  change (like a new `DEFINE INDEX`) applied without waiting for a
  data-driven resync, trigger one manually.

## Development

```bash
go build ./...
go vet ./...
go test ./...                        # unit tests, no external services needed
go test -tags=integration ./test/... # needs nats-server + surreal on PATH
```

## License

[MIT](LICENSE)
