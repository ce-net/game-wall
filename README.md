# game-wall — CE Wall, a shared message wall sharded across the mesh

CE Wall is an r/place-for-text: a realtime **guestbook / graffiti wall** whose append-only
message log is **sharded across the whole CE mesh by room**, hosted authoritatively, replicated
to content-addressed blobs, mirrored into a `ce-coord` replicated log, and **sealed against the
PoW chain**. It is built to *demonstrate that CE is a global supercomputer*, not to be one shallow
server: a post you make routes to the room's authoritative host on the mesh, which serializes it
into a global total order that every reader agrees on forever and that no host can secretly rewrite.

```
ce start                                # the local node must be running (this IS the libp2p mesh)
game-wall host --room main              # host one room here (authoritative single writer)
game-wall host --room main --room tokyo # host several rooms (independent shards) from one process
game-wall place --room tokyo --image ce-net/game-wall:latest
                                        # atlas-guided: pick the best mesh host and deploy the cell there
game-wall owner   --room tokyo          # which node rendezvous-hash assigns this room to
game-wall nearest --room tokyo          # the nearest live owner of this room (client view)
```

The browser frontend is `web/demos/wall/` — it talks **only** to the same-origin node bridge
(`window.__ceNode` or `/ce`) over `/mesh/*` + the `/mesh/messages/stream` SSE. It never contacts
`ce-net.com`, `/db`, `/rt`, or any remote origin (the old central-HTTP version was replaced).

## Architecture

```
            client (browser)                         room owner (mesh node)
  publish {t:post,name,body,nonce}  ──────►  ce-game/wall/<room>/in   (authenticated NodeId = author)
                                                     │
                                          Wall::post (THE single writer)
                                          • total order  (monotonic gap-free seq)
                                          • exactly-once  ((identity, nonce) dedup)
                                          • per-identity rate limit (authoritative clock)
                                                     │
                       ┌─────────────────────────────┼─────────────────────────────┐
                       ▼                              ▼                             ▼
              ce-coord RVec push            put_object snapshot            put_object commit + beacon
              (replicated log: STATE)       (blobs: REPLICATION)           (Seal: CONSENSUS)
                       │                              │                             │
   broadcast {t:wall,messages,head,host} ◄── ce-game/wall/<room>/state ──►  ...    /seal topic
```

Each **room** is an independent shard with a disjoint topic set and a disjoint `ce-coord` log, so
many rooms run on many nodes at once with **zero shared write state** — the horizontal-scale story.

## Crate layout

| Module | Pure? | Role |
|---|---|---|
| `log.rs` | yes (tested) | the authoritative append-only message `Wall`: total order, exactly-once, rate limit, bounded ring |
| `shard.rs` | yes (tested) | rendezvous-hash rooms to owners; latency-first `best_host` / `nearest_owner` |
| `wire.rs` | yes (tested) | JSON wire types (`ClientMsg` post/hello/bye, `WallState` snapshot) the browser speaks |
| `room.rs` | yes (tested) | topic naming, authenticated-message → log-append pipeline, snapshot builder, hue |
| `snapshot.rs` | yes (tested) | content-addressed `WallSnapshot` for replication/failover (rate limit + dedup survive) |
| `consensus.rs` | yes (tested) | canonical `LogCommit` (order-sensitive chain digest + contribution ledger) + chain `Seal` |
| `coord.rs` | partial | `RoomLog` over `ce_coord::RVec<Message>` — the single-writer replicated log mirror (STATE) |
| `director.rs` | no (mesh I/O) | the only module that calls the SDK: atlas/netgraph/mesh_deploy/put_object/beacon/channels |
| `lib.rs` | no (mesh I/O) | `run_room` — the real single-writer loop wiring it all together |
| `main.rs` | no | CLI: `host` / `place` / `owner` / `nearest` |

## Showcased CE capabilities — where each is wired, and what a live mesh shows

| Capability | Where it is REALLY wired | What a single node shows | What a live multi-node mesh shows |
|---|---|---|---|
| **DISTRIBUTED STATE** | `log.rs` authoritative append-only log; `coord.rs` mirrors every accepted message into a `ce_coord::RVec<Message>` single-writer replicated log (`RoomLog::writer`/`append`), opened in `run_room`. | the wall log advancing in total order; the RVec writer accepting pushes. | a second process opens `RoomLog::reader(coord, room, host_id)` and follows the *same* ordered log live; `await_version` blocks until a given message is visible. |
| **REPLICATION** | `snapshot.rs` (`WallSnapshot`) + `director::replicate_snapshot` → `put_object` (content-addressed blob), advertised on a DHT `snap` service and announced on a `snap` topic; `adopt_latest_snapshot` restores on startup. | snapshots written to the local blob store every ~5s; the CID is stable for equal state. | any node that fetches the CID caches it (every node a CDN edge); a re-sharded/failed-over owner pulls the freshest CID and resumes with bounded loss — and the rate limit / dedup state survives the handover. |
| **CONSENSUS** | total order from the single writer (`log.rs`); `consensus.rs` `LogCommit` folds the ordered history into an order-sensitive chain digest + contribution ledger; `director::seal_log` binds its CID to the live PoW `beacon` (`ce.beacon()`) and publishes a `Seal`. | the log's monotonic seq IS a local total order; a `Seal` is produced against the current chain tip. | a stranger re-fetches the commit by CID, recomputes the digest, and checks height/hash against the chain — proving the guestbook history and per-author credits are **unforgeable by the host** (a CRDT provably cannot agree this single order or stop credit inflation). |
| **LATENCY** | `director::gather_candidates` joins `ce.atlas()` capacity with `ce.netgraph()` measured RTT; `shard::best_host` (place) and `shard::nearest_owner` (client) are latency-first; the frontend drives realtime via `/mesh/messages/stream` SSE (never polling). | atlas/netgraph read locally; SSE pushes each state frame the instant it is published. | `place`/`nearest` pick the lowest-RTT capable owner; clients post to the host nearest them and see updates with no added per-hop latency. |
| **DISTRIBUTION** | `director::deploy_room_cell` → `ce.mesh_deploy(node_id, spec, grant)` places a room's authoritative cell on a chosen node; rooms advertised + discovered via `ce.advertise_service` / `ce.find_service`. | `owner`/`place`/`nearest` print decisions against the local atlas. | `place` actually deploys the `game-wall host --room <r>` cell onto the best remote node, and clients discover that owner over the DHT. |
| **CONCURRENCY** | `shard::room_owner` rendezvous-hash assigns each room to one owner with no coordinator; `host_rooms` runs many rooms concurrently as independent tokio tasks. | several rooms hosted from one process at once. | a busy wall's rooms spread evenly (`~1/N` each) across the mesh; only `~1/N` rooms move when a node joins/leaves (HRW), all computed identically everywhere. |
| **ECONOMY** | `director::open_hosting_channel` (`ce.channel_open`) + `sign_post_receipt` (`ce.sign_receipt`) — the per-post payment-channel path to pay a hosting node. | the channel/receipt calls compile against the real SDK. | a client opens a channel to the room host and signs an off-chain receipt per accepted post; the host redeems the highest via `channel_close` — hosting as a paid service. |
| **AUTH** | the author of every post is the **authenticated sender NodeId** the node delivers with each mesh message (`AppMessage::from`); the wire never carries an id. `mesh_deploy` accepts an optional `ce-cap` grant token. | identity is taken from `from`, never the payload — no central auth server. | a client cannot post as someone else or evade its own rate limit by claiming another identity; host authority on a placed cell is gated by the capability grant. |

### Deterministic cores are fully unit-tested

`cargo test` (run on Hetzner via `tools/remote-test.sh game-wall`) covers the parts that don't need a
live mesh: total-order monotonicity and cross-replay determinism, exactly-once dedup (incl. surviving
failover), per-identity rate limiting against the authoritative clock, ring eviction with a stable
global timeline, rendezvous-hash spread / even distribution / minimal-disruption-on-removal,
snapshot capture↔restore faithfulness (rate limit + dedup preserved), and the chain-digest /
contribution-ledger / `Seal` tamper detection (reorder, edit, and credit-inflation all change the
digest). The mesh I/O in `director.rs` / `lib.rs` is the thin wiring around those tested cores;
seeing the deploy/replicate/seal/coord paths end-to-end requires a running multi-node mesh.

### Build & test

```
cd ~/ce-net && tools/remote-test.sh game-wall --clippy   # → REMOTE-TEST game-wall: PASS
```

`ce-coord` depends on `ce-rs` via git; the `[patch."https://github.com/ce-net/ce-rs"]` in `Cargo.toml`
pins it to the same local `../ce-rs` path so the whole graph shares one `CeClient` type.
