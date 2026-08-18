# NATS hub + leaf node deployment

These are starting-point configs, not something to copy verbatim into
production. Every host, port, and secret is a placeholder.

## Topology

```
primary host                    hub host (can be the same host)
┌─────────────┐                 ┌──────────────────┐
│ SurrealDB    │                 │ nats-server        │
│ (writer)     │                 │  --config hub.conf │
│              │◄── polls ───────┤  JetStream          │
│ surfeed      │   SHOW CHANGES  │  (stream:           │
│  capture     ├──publishes─────►│   SURFEED_CHANGES)  │
└─────────────┘                 └─────────▲──────────┘
                                            │ leafnode link
                                            │ (replica dials OUT)
                        ┌───────────────────┴───────────────────┐
                        │ replica host (homelab / small VPS)      │
                        │ ┌─────────────┐   ┌──────────────────┐ │
                        │ │ nats-server  │   │ SurrealDB          │ │
                        │ │ --config     │   │ (single-node,      │ │
                        │ │  leaf.conf   │   │  RocksDB/SurrealKV)│ │
                        │ │ (mirrors the │◄──┤ surfeed apply      │ │
                        │ │  stream      │   │  (durable          │ │
                        │ │  locally)    │   │   consumer per     │ │
                        │ └─────────────┘   │   replica)          │ │
                        │                    └──────────────────┘ │
                        └─────────────────────────────────────────┘
```

## Setup order

1. Start the hub: `nats-server --config hub.conf`.
2. On the primary, run `surfeed capture -config capture.yaml` — it creates
   the `SURFEED_CHANGES` stream on the hub the first time it runs.
3. Start each replica's leaf: `nats-server --config leaf.conf` (with
   `REPLICA_ID` and the hub address/credential filled in).
4. **Provision the leaf's local mirror of the stream** (see below) before
   starting `surfeed apply` — this is what makes the leaf survive a hub
   outage with a locally buffered backlog rather than just proxying
   through a link that might be down.
5. Start `surfeed apply -config apply.yaml` on the replica, pointed at its
   local leaf (`nats://127.0.0.1:4222` by default).

## Provisioning the leaf's stream mirror

`surfeed apply` looks up its stream by name and, if it doesn't already
exist, creates a plain empty one — that's the right behavior for local
single-node development, but in a leaf-node deployment you want the
replica's copy of the stream to be a **mirror** of the hub's stream, so
messages that arrived while the leaf was disconnected are pulled in once it
reconnects and are retained locally during future outages. Provision it
once, before the first `surfeed apply` run, using the `nats` CLI against
the leaf:

```bash
nats --server nats://127.0.0.1:4222 stream add SURFEED_CHANGES \
  --mirror SURFEED_CHANGES \
  --mirror-domain hub \
  --subjects '' \
  --storage file \
  --retention limits \
  --defaults
```

(Requires the hub's `jetstream` block to declare `domain: hub`, and the
leaf's to declare a domain of its own, e.g. `domain: replica-1`, so the
mirror can address the hub's stream unambiguously across the leaf link —
add `domain: hub` / `domain: replica-1` to `hub.conf` / `leaf.conf`
respectively if you use this. See NATS's leafnode + JetStream domain docs
for the authoritative reference: this is the one piece of NATS topology
worth reading their docs for directly rather than trusting a paraphrase.)

Once `surfeed apply` finds this mirror already in place, `EnsureStream`
leaves it alone rather than reconciling it into a plain stream — that
check exists specifically so this provisioning step is never silently
undone by a routine restart.

## A known simplification: resync snapshots need a live hub link

Regular change events flow through the mirrored stream and are durable
across an outage. The EXPORT/IMPORT resync snapshot (used for both new-
replica bootstrap and retention-gap recovery) is stored in a JetStream
Object Store on the hub instead, and `surfeed apply` fetches it directly
when it needs one. That fetch requires the leaf-hub link to be up at the
moment the resync is applied — acceptable in practice, since a resync is
either triggered while capture and the hub are both live (the normal
retention-gap case) or run deliberately when bootstrapping a new replica
(where you'd have connectivity anyway). If you want snapshot fetches to
also tolerate being offline at exactly that moment, mirror the object
store's underlying stream (`OBJ_<bucket>`, e.g. `OBJ_SURFEED_CHANGES_SNAPSHOTS`)
the same way as above.

## TLS and auth

The example configs use a shared leafnode username/password over TLS. For
anything beyond a quick start, prefer NATS's decentralized JWT/NKey auth
(`nsc`) — the shared-secret model doesn't give you per-replica revocation.
